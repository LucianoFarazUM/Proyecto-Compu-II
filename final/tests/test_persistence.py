"""Pruebas del repositorio Postgres (Fase 3, D2 y D8).

La suite normal usa una conexión falsa para verificar SQL, parámetros y commits
sin requerir un servidor. La validación contra Postgres real se hizo con un
contenedor temporal durante el desarrollo de la fase.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from telemetry.persistence import AgentState, Event, Metric, Repository, connect, init_schema


class FakeCursor:
    def __init__(self, conn: FakeConnection) -> None:
        self.conn = conn
        self._rows: list[Any] = []
        self.rowcount = 0

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *exc_info: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.executed.append((sql, params))
        self._rows = list(self.conn.rows.pop(0)) if self.conn.rows else []
        if self.conn.rowcounts:
            self.rowcount = self.conn.rowcounts.pop(0)
        else:
            self.rowcount = len(self._rows)

    def fetchone(self) -> Any:
        return self._rows.pop(0) if self._rows else None

    def fetchall(self) -> list[Any]:
        rows = self._rows
        self._rows = []
        return rows


class FakeConnection:
    autocommit = False

    def __init__(
        self,
        *,
        rows: list[list[Any]] | None = None,
        rowcounts: list[int] | None = None,
    ) -> None:
        self.rows = rows or []
        self.rowcounts = rowcounts or []
        self.executed: list[tuple[str, Any]] = []
        self.commits = 0
        self.row_factories: list[Any] = []

    def cursor(self, *, row_factory: Any = None) -> FakeCursor:
        self.row_factories.append(row_factory)
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _metric(seq: int = 1) -> Metric:
    return Metric(
        agent_id="host-1",
        session_id="session-1",
        seq=seq,
        agent_ts=_now(),
        cpu=12.5,
        ram=40.0,
        disk=77.0,
    )


def test_insert_metric_dedupes_and_commits() -> None:
    conn = FakeConnection(rows=[[(1,)], []])
    repo = Repository(conn)  # type: ignore[arg-type]

    assert repo.insert_metric(_metric()) is True
    assert repo.insert_metric(_metric()) is False
    assert "ON CONFLICT (agent_id, session_id, seq) DO NOTHING" in conn.executed[0][0]
    assert conn.commits == 2


def test_insert_metric_can_defer_commit() -> None:
    conn = FakeConnection(rows=[[(1,)]])
    repo = Repository(conn)  # type: ignore[arg-type]

    assert repo.insert_metric(_metric(), commit=False) is True
    assert conn.commits == 0


def test_insert_event_returns_id() -> None:
    conn = FakeConnection(rows=[[(42,)]])
    repo = Repository(conn)  # type: ignore[arg-type]

    event_id = repo.insert_event(Event("connect", agent_id="host-1", detail={"x": 1}))

    assert event_id == 42
    assert "INSERT INTO events" in conn.executed[0][0]
    assert conn.commits == 1


def test_upsert_agent_state_uses_monotonic_seq() -> None:
    conn = FakeConnection()
    repo = Repository(conn)  # type: ignore[arg-type]

    repo.upsert_agent_state(AgentState("host-1", state="alive", last_seq=5))

    sql = conn.executed[0][0]
    assert "ON CONFLICT (agent_id) DO UPDATE" in sql
    assert "GREATEST(COALESCE(agents.last_seq, 0)" in sql
    assert conn.commits == 1


def test_purge_older_than_returns_total_deleted() -> None:
    conn = FakeConnection(rowcounts=[3, 2, 1])
    repo = Repository(conn)  # type: ignore[arg-type]

    deleted = repo.purge_older_than(7, now=_now())

    assert deleted == 6
    assert [sql for sql, _ in conn.executed] == [
        "DELETE FROM metrics WHERE server_recv_ts < %s",
        "DELETE FROM events WHERE ts < %s",
        "DELETE FROM agents WHERE last_seen_ts IS NOT NULL AND last_seen_ts < %s",
    ]
    assert conn.commits == 1


def test_purge_rejects_negative_days() -> None:
    repo = Repository(FakeConnection())  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        repo.purge_older_than(-1)


def test_list_metrics_builds_filters_and_limit() -> None:
    now = _now()
    conn = FakeConnection(rows=[[{"id": 1, "agent_id": "host-1"}]])
    repo = Repository(conn)  # type: ignore[arg-type]

    rows = repo.list_metrics(
        "host-1",
        from_ts=now - timedelta(hours=1),
        to_ts=now,
        limit=10,
    )

    assert rows == [{"id": 1, "agent_id": "host-1"}]
    sql, params = conn.executed[0]
    assert "server_recv_ts >= %s" in sql
    assert "server_recv_ts <= %s" in sql
    assert params == ["host-1", now - timedelta(hours=1), now, 10]
    assert conn.row_factories[0] is not None


def test_list_events_builds_optional_filters() -> None:
    now = _now()
    conn = FakeConnection(rows=[[{"id": 1}]])
    repo = Repository(conn)  # type: ignore[arg-type]

    repo.list_events(agent_id="host-1", from_ts=now, limit=5)

    sql, params = conn.executed[0]
    assert "agent_id = %s" in sql
    assert "ts >= %s" in sql
    assert params == ["host-1", now, 5]


def test_list_rejects_invalid_limit() -> None:
    repo = Repository(FakeConnection())  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        repo.list_metrics("host-1", limit=0)
    with pytest.raises(ValueError):
        repo.list_events(limit=0)


def test_init_schema_executes_ddl_and_commits() -> None:
    conn = FakeConnection()

    init_schema(conn)  # type: ignore[arg-type]

    sql = conn.executed[0][0]
    assert "CREATE TABLE IF NOT EXISTS metrics" in sql
    assert "CREATE TABLE IF NOT EXISTS events" in sql
    assert "CREATE TABLE IF NOT EXISTS agents" in sql
    assert conn.commits == 1


def test_connect_normalizes_sqlalchemy_psycopg_url(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_connect(url: str, *, autocommit: bool = False) -> object:
        captured["url"] = url
        captured["autocommit"] = autocommit
        return object()

    monkeypatch.setattr("telemetry.persistence.db.psycopg.connect", fake_connect)

    connect(
        "postgresql+psycopg://telemetry:telemetry@localhost:5432/telemetry",
        autocommit=True,
    )

    assert captured == {
        "url": "postgresql://telemetry:telemetry@localhost:5432/telemetry",
        "autocommit": True,
    }


def test_connect_rejects_empty_url() -> None:
    with pytest.raises(ValueError):
        connect("")
