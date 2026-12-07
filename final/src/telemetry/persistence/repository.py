"""Repositorio Postgres con escrituras idempotentes (Fase 3, D8)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

_INSERT_METRIC = """
INSERT INTO metrics (
    agent_id, session_id, seq, agent_ts, server_recv_ts, cpu, ram, disk
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (agent_id, session_id, seq) DO NOTHING
RETURNING id
"""

_INSERT_EVENT = """
INSERT INTO events (ts, agent_id, type, detail)
VALUES (%s, %s, %s, %s)
RETURNING id
"""

_UPSERT_AGENT = """
INSERT INTO agents (
    agent_id, hostname, state, last_seen_ts, current_interval, last_seq, updated_ts
)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (agent_id) DO UPDATE SET
    hostname = COALESCE(EXCLUDED.hostname, agents.hostname),
    state = COALESCE(EXCLUDED.state, agents.state),
    last_seen_ts = COALESCE(EXCLUDED.last_seen_ts, agents.last_seen_ts),
    current_interval = COALESCE(EXCLUDED.current_interval, agents.current_interval),
    last_seq = GREATEST(COALESCE(agents.last_seq, 0), COALESCE(EXCLUDED.last_seq, 0)),
    updated_ts = EXCLUDED.updated_ts
RETURNING agent_id
"""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class Metric:
    agent_id: str
    session_id: str
    seq: int
    agent_ts: datetime
    cpu: float | None = None
    ram: float | None = None
    disk: float | None = None


@dataclass(frozen=True, slots=True)
class Event:
    type: str
    ts: datetime | None = None
    agent_id: str | None = None
    detail: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class AgentState:
    agent_id: str
    hostname: str | None = None
    state: str | None = None
    last_seen_ts: datetime | None = None
    current_interval: int | None = None
    last_seq: int | None = None
    updated_ts: datetime | None = None


class Repository:
    """Operaciones de persistencia sobre una conexión Postgres."""

    def __init__(self, conn: Connection[Any]) -> None:
        self.conn = conn

    def _finish(self, commit: bool) -> None:
        if commit and not self.conn.autocommit:
            self.conn.commit()

    def insert_metric(
        self,
        metric: Metric,
        *,
        server_recv_ts: datetime | None = None,
        commit: bool = True,
    ) -> bool:
        """Inserta una métrica; devuelve ``False`` si ya existía por dedupe."""
        received = server_recv_ts or _utcnow()

        with self.conn.cursor() as cur:
            cur.execute(
                _INSERT_METRIC,
                (
                    metric.agent_id,
                    metric.session_id,
                    metric.seq,
                    metric.agent_ts,
                    received,
                    metric.cpu,
                    metric.ram,
                    metric.disk,
                ),
            )
            inserted = cur.fetchone() is not None

        self._finish(commit)
        return inserted

    def insert_event(self, event: Event, *, commit: bool = True) -> int:
        """Inserta un evento y devuelve su id."""
        with self.conn.cursor() as cur:
            cur.execute(
                _INSERT_EVENT,
                (
                    event.ts or _utcnow(),
                    event.agent_id,
                    event.type,
                    Jsonb(event.detail or {}),
                ),
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("Postgres no devolvió el id del evento")

        self._finish(commit)
        return int(row[0])

    def upsert_agent_state(self, state: AgentState, *, commit: bool = True) -> None:
        """Crea o actualiza el estado de un agente."""
        with self.conn.cursor() as cur:
            cur.execute(
                _UPSERT_AGENT,
                (
                    state.agent_id,
                    state.hostname,
                    state.state,
                    state.last_seen_ts,
                    state.current_interval,
                    state.last_seq,
                    state.updated_ts or _utcnow(),
                ),
            )

        self._finish(commit)

    def purge_older_than(
        self,
        days: int,
        *,
        now: datetime | None = None,
        commit: bool = True,
    ) -> int:
        """Borra métricas, eventos y agentes anteriores al corte; devuelve filas."""
        if days < 0:
            raise ValueError("days no puede ser negativo")

        cutoff = (now or _utcnow()) - timedelta(days=days)
        deleted = 0

        with self.conn.cursor() as cur:
            cur.execute(
                "DELETE FROM metrics WHERE server_recv_ts < %s", (cutoff,)
            )
            deleted += max(cur.rowcount, 0)

            cur.execute("DELETE FROM events WHERE ts < %s", (cutoff,))
            deleted += max(cur.rowcount, 0)

            cur.execute(
                "DELETE FROM agents "
                "WHERE last_seen_ts IS NOT NULL AND last_seen_ts < %s",
                (cutoff,),
            )
            deleted += max(cur.rowcount, 0)

        self._finish(commit)
        return deleted

    def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT * FROM agents WHERE agent_id = %s", (agent_id,))
            return cur.fetchone()

    def list_agents(self) -> list[dict[str, Any]]:
        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT * FROM agents ORDER BY agent_id")
            return list(cur.fetchall())

    def list_metrics(
        self,
        agent_id: str,
        *,
        from_ts: datetime | None = None,
        to_ts: datetime | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        _validate_limit(limit)
        sql = "SELECT * FROM metrics WHERE agent_id = %s"
        params: list[Any] = [agent_id]

        if from_ts is not None:
            sql += " AND server_recv_ts >= %s"
            params.append(from_ts)
        if to_ts is not None:
            sql += " AND server_recv_ts <= %s"
            params.append(to_ts)

        sql += " ORDER BY server_recv_ts DESC LIMIT %s"
        params.append(limit)

        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def list_events(
        self,
        *,
        agent_id: str | None = None,
        from_ts: datetime | None = None,
        to_ts: datetime | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        _validate_limit(limit)
        sql = "SELECT * FROM events WHERE TRUE"
        params: list[Any] = []

        if agent_id is not None:
            sql += " AND agent_id = %s"
            params.append(agent_id)
        if from_ts is not None:
            sql += " AND ts >= %s"
            params.append(from_ts)
        if to_ts is not None:
            sql += " AND ts <= %s"
            params.append(to_ts)

        sql += " ORDER BY ts DESC LIMIT %s"
        params.append(limit)

        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())


def _validate_limit(limit: int) -> None:
    if limit <= 0:
        raise ValueError("limit debe ser mayor que cero")


__all__ = [
    "AgentState",
    "Event",
    "Metric",
    "Repository",
]
