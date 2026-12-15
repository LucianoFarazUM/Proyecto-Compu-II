"""Tareas Celery de procesamiento y persistencia (Fase 4, D1/D2/D8).

Las tareas son stateless: reciben payloads JSON y usan Postgres/Redis como
estado externo. La idempotencia de métricas la garantiza la DB
(``UNIQUE(agent_id, session_id, seq)`` + ``ON CONFLICT DO NOTHING``).
"""

from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any, Mapping

import redis

from ..celery_app import TASKS_QUEUE, app
from ..config import Settings, load_settings
from ..persistence import AgentState, Event, Metric, Repository, connect, init_schema
from ..protocol import ProtocolError, validate_message

PROCESSED_METRICS_CHANNEL = "processed_metrics"


def _settings(settings: Settings | None = None) -> Settings:
    return settings or load_settings(None)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _coerce_utc(dt: datetime | str | int | float | None) -> datetime:
    """Normaliza timestamps a datetime UTC."""
    if dt is None:
        return _utcnow()
    if isinstance(dt, datetime):
        value = dt
    elif isinstance(dt, (int, float)):
        # Epoch en segundos (acepta ms grandes por compatibilidad).
        seconds = float(dt)
        if seconds > 1_000_000_000_000:
            seconds = seconds / 1000.0
        value = datetime.fromtimestamp(seconds, tz=timezone.utc)
    elif isinstance(dt, str):
        text = dt.replace("Z", "+00:00")
        value = datetime.fromisoformat(text)
    else:
        raise ValueError(f"timestamp no soportado: {dt!r}")

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def normalize_metric_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Valida un mensaje ``metric`` y devuelve un payload normalizado."""
    message = validate_message(payload)
    if message.get("type") != "metric":
        raise ProtocolError("invalid_type", "se esperaba un mensaje metric", field="type")

    ts_ms = int(message["ts"])
    agent_ts = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    normalized = {
        "agent_id": str(message["agent_id"]),
        "session_id": str(message["session_id"]),
        "seq": int(message["seq"]),
        "ts": ts_ms,
        "agent_ts": agent_ts,
        "cpu": float(message["cpu"]),
        "ram": float(message["ram"]),
        "disk": float(message["disk"]),
    }
    return normalized


def compute_metric_flags(
    cpu: float, *, trigger_threshold: float, recover_threshold: float
) -> dict[str, bool]:
    """Derivados/flags simples usados por el gestor y el dashboard."""
    return {
        "cpu_high": cpu >= trigger_threshold,
        "cpu_recover": cpu < recover_threshold,
    }


def build_processed_metric(
    normalized: Mapping[str, Any],
    *,
    server_recv_ts: datetime,
    settings: Settings,
) -> dict[str, Any]:
    """Construye el resumen publicado en ``processed_metrics``."""
    cpu = float(normalized["cpu"])
    flags = compute_metric_flags(
        cpu,
        trigger_threshold=settings.control.trigger_threshold,
        recover_threshold=settings.control.recover_threshold,
    )
    return {
        "agent_id": normalized["agent_id"],
        "session_id": normalized["session_id"],
        "seq": int(normalized["seq"]),
        "agent_ts": normalized["agent_ts"].isoformat(),
        "server_recv_ts": server_recv_ts.isoformat(),
        "cpu": cpu,
        "ram": float(normalized["ram"]),
        "disk": float(normalized["disk"]),
        "flags": flags,
    }


def _publish_processed_metric(summary: Mapping[str, Any], settings: Settings) -> None:
    client = redis.Redis.from_url(settings.redis_url)
    try:
        client.publish(PROCESSED_METRICS_CHANNEL, json.dumps(summary, separators=(",", ":")))
    finally:
        client.close()


def _metric_from_normalized(normalized: Mapping[str, Any]) -> Metric:
    return Metric(
        agent_id=str(normalized["agent_id"]),
        session_id=str(normalized["session_id"]),
        seq=int(normalized["seq"]),
        agent_ts=normalized["agent_ts"],
        cpu=float(normalized["cpu"]),
        ram=float(normalized["ram"]),
        disk=float(normalized["disk"]),
    )


@app.task(name="telemetry.workers.tasks.process_metric", acks_late=True)
def process_metric(payload: dict[str, Any]) -> dict[str, Any]:
    """Valida, normaliza, persiste y publica una métrica."""
    settings = _settings()
    normalized = normalize_metric_payload(payload)
    server_recv_ts = _utcnow()
    summary = build_processed_metric(
        normalized, server_recv_ts=server_recv_ts, settings=settings
    )

    conn = connect(settings.db_url)
    try:
        init_schema(conn)
        repo = Repository(conn)
        inserted = repo.insert_metric(
            _metric_from_normalized(normalized),
            server_recv_ts=server_recv_ts,
            commit=True,
        )
    finally:
        conn.close()

    summary["inserted"] = inserted
    # Publicar siempre: si el ACK de Celery se perdió tras persistir, el retry
    # debe volver a publicar el resumen (idempotencia de DB ya lo protege).
    _publish_processed_metric(summary, settings)
    return summary


@app.task(name="telemetry.workers.tasks.persist_event", acks_late=False)
def persist_event(payload: dict[str, Any]) -> dict[str, Any]:
    """Persiste un evento del sistema en Postgres.

    ``acks_late=False`` porque la tabla ``events`` no tiene clave natural de
    dedupe; reentregar tras un ACK perdido duplicaría el evento.
    """
    settings = _settings()
    event = Event(
        type=str(payload["type"]),
        ts=_coerce_utc(payload.get("ts")),
        agent_id=payload.get("agent_id"),
        detail=payload.get("detail") or {},
    )

    conn = connect(settings.db_url)
    try:
        init_schema(conn)
        repo = Repository(conn)
        event_id = repo.insert_event(event, commit=True)
    finally:
        conn.close()

    return {"id": event_id, "type": event.type, "agent_id": event.agent_id}


@app.task(name="telemetry.workers.tasks.update_agent_state", acks_late=True)
def update_agent_state(payload: dict[str, Any]) -> dict[str, Any]:
    """Actualiza el estado visible de un agente en Postgres."""
    settings = _settings()
    updated_ts = _coerce_utc(payload.get("updated_ts"))
    last_seen = payload.get("last_seen_ts")
    state = AgentState(
        agent_id=str(payload["agent_id"]),
        hostname=payload.get("hostname"),
        state=payload.get("state"),
        last_seen_ts=_coerce_utc(last_seen) if last_seen is not None else None,
        current_interval=payload.get("current_interval"),
        last_seq=payload.get("last_seq"),
        updated_ts=updated_ts,
    )

    conn = connect(settings.db_url)
    try:
        init_schema(conn)
        repo = Repository(conn)
        repo.upsert_agent_state(state, commit=True)
    finally:
        conn.close()

    result = asdict(state)
    result["updated_ts"] = state.updated_ts.isoformat() if state.updated_ts else None
    if state.last_seen_ts is not None:
        result["last_seen_ts"] = state.last_seen_ts.isoformat()
    return result


@app.task(name="telemetry.workers.tasks.purge", acks_late=True)
def purge(days: int | None = None) -> dict[str, Any]:
    """Purga datos antiguos; se ejecuta manualmente (sin Beat)."""
    settings = _settings()
    retention_days = settings.retention.purge_days if days is None else int(days)
    conn = connect(settings.db_url)
    try:
        init_schema(conn)
        repo = Repository(conn)
        deleted = repo.purge_older_than(retention_days, commit=True)
    finally:
        conn.close()
    return {"deleted": deleted, "days": retention_days}


def run_purge(settings: Settings | None = None) -> dict[str, Any]:
    """Ejecuta la purga de forma síncrona (usado por CLI)."""
    resolved = _settings(settings)
    return purge.run(days=resolved.retention.purge_days)


__all__ = [
    "PROCESSED_METRICS_CHANNEL",
    "build_processed_metric",
    "compute_metric_flags",
    "normalize_metric_payload",
    "persist_event",
    "process_metric",
    "purge",
    "run_purge",
    "update_agent_state",
]
