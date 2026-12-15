"""Pruebas de Fase 4: Celery app y tareas."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from telemetry.celery_app import TASKS_QUEUE, create_celery_app
from telemetry.config import Settings
from telemetry.persistence import AgentState, Event, Metric
from telemetry.protocol import ProtocolError
from telemetry.workers.tasks import (
    PROCESSED_METRICS_CHANNEL,
    build_processed_metric,
    compute_metric_flags,
    normalize_metric_payload,
    persist_event,
    process_metric,
    purge,
    run_purge,
    update_agent_state,
)


class FakeCursor:
    def __init__(self, conn: "FakeConnection") -> None:
        self.conn = conn
        self._rows: list[Any] = []
        self.rowcount = 0

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *exc_info: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.executed.append((sql, params))
        self._rows = list(self.conn.rows.pop(0)) if self.conn.rows else []
        self.rowcount = self.conn.rowcounts.pop(0) if self.conn.rowcounts else len(self._rows)

    def fetchone(self) -> Any:
        return self._rows.pop(0) if self._rows else None

    def fetchall(self) -> list[Any]:
        rows = self._rows
        self._rows = []
        return rows


class FakeConnection:
    autocommit = False

    def __init__(self, *, rows: list[list[Any]] | None = None, rowcounts: list[int] | None = None) -> None:
        self.rows = rows or []
        self.rowcounts = rowcounts or []
        self.executed: list[tuple[str, Any]] = []
        self.commits = 0
        self.closed = False

    def cursor(self, *, row_factory: Any = None) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        self.closed = True


class FakeRedisClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []
        self.closed = False

    def publish(self, channel: str, message: str) -> int:
        self.published.append((channel, message))
        return 1

    def close(self) -> None:
        self.closed = True


def _metric_payload() -> dict[str, Any]:
    return {
        "v": 1,
        "type": "metric",
        "agent_id": "host-1",
        "session_id": "sess-1",
        "seq": 7,
        "ts": 1_700_000_000_000,
        "cpu": 95.5,
        "ram": 40.0,
        "disk": 70.0,
    }


def test_celery_app_uses_tasks_queue_and_json() -> None:
    settings = Settings(redis_url="redis://redis:6379/9")
    app = create_celery_app(settings)

    assert app.conf.task_default_queue == TASKS_QUEUE
    assert app.conf.task_serializer == "json"
    assert app.conf.accept_content == ["json"]
    assert app.conf.result_serializer == "json"
    assert app.conf.task_acks_late is True
    assert app.conf.task_reject_on_worker_lost is True
    assert app.conf.task_routes in (None, {}, [])


def test_normalize_metric_payload_validates_and_converts_ts() -> None:
    normalized = normalize_metric_payload(_metric_payload())

    assert normalized["agent_id"] == "host-1"
    assert normalized["session_id"] == "sess-1"
    assert normalized["seq"] == 7
    assert normalized["cpu"] == 95.5
    assert normalized["agent_ts"] == datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc)


def test_normalize_metric_payload_rejects_non_metric() -> None:
    payload = _metric_payload()
    payload["type"] = "heartbeat"
    del payload["cpu"]
    del payload["ram"]
    del payload["disk"]
    with pytest.raises(ProtocolError):
        normalize_metric_payload(payload)


def test_compute_metric_flags() -> None:
    flags = compute_metric_flags(95.0, trigger_threshold=90.0, recover_threshold=75.0)
    assert flags == {"cpu_high": True, "cpu_recover": False}
    flags = compute_metric_flags(10.0, trigger_threshold=90.0, recover_threshold=75.0)
    assert flags == {"cpu_high": False, "cpu_recover": True}


def test_build_processed_metric_contains_flags() -> None:
    settings = Settings()
    normalized = normalize_metric_payload(_metric_payload())
    summary = build_processed_metric(
        normalized,
        server_recv_ts=datetime(2026, 1, 1, tzinfo=timezone.utc),
        settings=settings,
    )

    assert summary["agent_id"] == "host-1"
    assert summary["seq"] == 7
    assert summary["flags"]["cpu_high"] is True
    assert summary["server_recv_ts"] == "2026-01-01T00:00:00+00:00"


def test_process_metric_persists_and_publishes(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(redis_url="redis://redis:6379/0", db_url="postgresql://db")
    conn = FakeConnection(rows=[[(1,)]])  # insert_metric returning id
    redis_client = FakeRedisClient()

    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: conn)
    monkeypatch.setattr("telemetry.workers.tasks.redis.Redis.from_url", lambda url: redis_client)

    result = process_metric.run(_metric_payload())

    assert result["inserted"] is True
    assert result["flags"]["cpu_high"] is True
    assert len(redis_client.published) == 1
    channel, message = redis_client.published[0]
    assert channel == PROCESSED_METRICS_CHANNEL
    assert '"agent_id":"host-1"' in message
    assert "INSERT INTO metrics" in conn.executed[0][0]
    assert conn.commits == 1
    assert conn.closed is True
    assert redis_client.closed is True


def test_process_metric_duplicate_still_publishes(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(redis_url="redis://redis:6379/0", db_url="postgresql://db")
    conn = FakeConnection(rows=[[]])  # ON CONFLICT DO NOTHING -> no row
    redis_client = FakeRedisClient()

    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: conn)
    monkeypatch.setattr("telemetry.workers.tasks.redis.Redis.from_url", lambda url: redis_client)

    result = process_metric.run(_metric_payload())

    assert result["inserted"] is False
    assert len(redis_client.published) == 1
    assert conn.commits == 1


def test_persist_event_task(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(db_url="postgresql://db")
    conn = FakeConnection(rows=[[(99,)]])
    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: conn)

    result = persist_event.run({"type": "connect", "agent_id": "host-1", "detail": {"ip": "1.2.3.4"}})

    assert result == {"id": 99, "type": "connect", "agent_id": "host-1"}
    sql, params = conn.executed[0]
    assert "INSERT INTO events" in sql
    assert params[1] == "host-1"
    assert params[2] == "connect"
    assert conn.closed is True


def test_update_agent_state_task(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(db_url="postgresql://db")
    conn = FakeConnection()
    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: conn)

    result = update_agent_state.run(
        {
            "agent_id": "host-1",
            "hostname": "host-1.local",
            "state": "alive",
            "last_seen_ts": "2026-01-01T00:00:00+00:00",
            "current_interval": 10,
            "last_seq": 7,
        }
    )

    assert result["agent_id"] == "host-1"
    assert result["state"] == "alive"
    assert result["last_seq"] == 7
    assert "INSERT INTO agents" in conn.executed[0][0]
    assert conn.closed is True


def test_purge_task_uses_settings_default(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(db_url="postgresql://db")
    settings.retention.purge_days = 15
    conn = FakeConnection(rowcounts=[2, 1, 0])
    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: conn)

    result = purge.run()

    assert result == {"deleted": 3, "days": 15}
    assert len(conn.executed) == 3
    assert conn.closed is True


def test_purge_task_accepts_explicit_days(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(db_url="postgresql://db")
    conn = FakeConnection(rowcounts=[0, 0, 0])
    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: conn)

    result = purge.run(days=3)

    assert result == {"deleted": 0, "days": 3}


def test_run_purge_uses_resolved_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(db_url="postgresql://db")
    settings.retention.purge_days = 9
    called: dict[str, Any] = {}

    def fake_run(*, days=None):
        called["days"] = days
        return {"deleted": 0, "days": days}

    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.purge.run", fake_run)

    result = run_purge(settings)

    assert called["days"] == 9
    assert result["days"] == 9
