from __future__ import annotations

import asyncio
import queue
import threading
import time
from typing import Any, Callable

from fastapi.testclient import TestClient

from telemetry.agent.client import AgentClient
from telemetry.agent.collector import HostMetrics
from telemetry.api.main import create_api_app
from telemetry.config import Settings
from telemetry.control.manager import AdaptiveManager
from telemetry.server.app import TelemetryServer
from telemetry.workers.tasks import (
    persist_event,
    process_metric,
    update_agent_state,
)


class InMemoryCursor:
    def __init__(self, store: dict[str, Any]) -> None:
        self.store = store
        self.row: tuple[Any, ...] | None = None
        self.rowcount = 0

    def __enter__(self) -> "InMemoryCursor":
        return self

    def __exit__(self, *exc_info: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.row = None
        if "INSERT INTO metrics" in sql:
            key = (params[0], params[1], params[2])
            if key not in self.store["metric_keys"]:
                self.store["metric_keys"].add(key)
                self.store["metrics"].append(
                    {
                        "agent_id": params[0],
                        "session_id": params[1],
                        "seq": params[2],
                        "cpu": params[5],
                        "ram": params[6],
                        "disk": params[7],
                    }
                )
                self.row = (len(self.store["metrics"]),)
        elif "INSERT INTO events" in sql:
            self.store["events"].append(
                {
                    "type": params[2],
                    "agent_id": params[1],
                    "detail": getattr(params[3], "obj", params[3]),
                }
            )
            self.row = (len(self.store["events"]),)
        elif "INSERT INTO agents" in sql:
            self.store["agents"][params[0]] = {
                "agent_id": params[0],
                "hostname": params[1],
                "state": params[2],
                "current_interval": params[4],
                "last_seq": params[5],
            }
            self.row = (params[0],)

    def fetchone(self) -> Any:
        return self.row

    def fetchall(self) -> list[Any]:
        return []


class InMemoryConnection:
    autocommit = False

    def __init__(self, store: dict[str, Any]) -> None:
        self.store = store
        self.commits = 0

    def cursor(self) -> InMemoryCursor:
        return InMemoryCursor(self.store)

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        return None


class StoredRepository:
    def __init__(self, store: dict[str, Any], manager: AdaptiveManager) -> None:
        self.store = store
        self.manager = manager

    def _agent_row(self, row: dict[str, Any]) -> dict[str, Any]:
        result = dict(row)
        state = self.manager.machine.get_state(str(row["agent_id"]))
        if state is not None:
            result["state"] = state.state
            result["current_interval"] = (
                self.manager.settings.control.interval_intensive
                if state.state == "INTENSIVO"
                else self.manager.settings.control.interval_normal
            )
        return result

    def list_agents(self) -> list[dict[str, Any]]:
        return [self._agent_row(row) for row in self.store["agents"].values()]

    def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        row = self.store["agents"].get(agent_id)
        return self._agent_row(row) if row else None

    def list_metrics(
        self,
        agent_id: str,
        *,
        from_ts: Any = None,
        to_ts: Any = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        return [m for m in self.store["metrics"] if m["agent_id"] == agent_id][:limit]

    def list_events(
        self,
        *,
        agent_id: str | None = None,
        from_ts: Any = None,
        to_ts: Any = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        events = self.store["events"]
        if agent_id is not None:
            events = [e for e in events if e["agent_id"] == agent_id]
        return events[:limit]


def _store() -> dict[str, Any]:
    return {"metrics": [], "metric_keys": set(), "events": [], "agents": {}}


def _patch_storage(
    monkeypatch: Any,
    settings: Settings,
    store: dict[str, Any],
    publish: Callable[[dict[str, Any]], None],
) -> None:
    monkeypatch.setattr("telemetry.workers.tasks._settings", lambda s=None: settings)
    monkeypatch.setattr("telemetry.workers.tasks.init_schema", lambda conn: None)
    monkeypatch.setattr("telemetry.workers.tasks.connect", lambda db_url: InMemoryConnection(store))
    monkeypatch.setattr(
        "telemetry.workers.tasks._publish_processed_metric",
        lambda summary, resolved: publish(summary),
    )


def _wait(predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def test_agent_server_task_manager_api_pipeline(monkeypatch: Any) -> None:
    settings = Settings(
        auth_token="tok",
        redis_url="redis://fake:6379/0",
        db_url="postgresql://fake/telemetry",
    )
    settings.control.interval_normal = 10
    settings.control.interval_intensive = 1
    settings.control.min_dwell = 0
    settings.control.trigger_sustain = 3
    settings.control.max_intensive_agents = 10

    store = _store()
    commands_q: queue.Queue = queue.Queue()
    state_q: queue.Queue = queue.Queue()
    manager = AdaptiveManager(
        settings,
        commands_q=commands_q,
        state_q=state_q,
        clock=lambda: 100.0,
        dispatch_event=lambda event: store["events"].append(event),
    )
    _patch_storage(monkeypatch, settings, store, manager.process_metric)

    headers = {"Authorization": "Bearer tok"}

    async def scenario() -> None:
        server = TelemetryServer(
            host="127.0.0.1",
            port=0,
            auth_token=settings.auth_token,
            redis_url=settings.redis_url,
            enable_stats_reporter=False,
            state_q=state_q,
            dispatch_metric=lambda payload: process_metric.run(payload),
            dispatch_event=lambda payload: persist_event.run(payload),
            dispatch_agent_state=lambda payload: update_agent_state.run(payload),
        )
        await server.start(commands_q=commands_q)
        port = server._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

        agent = AgentClient(
            server_host="127.0.0.1",
            server_port=port,
            agent_id="e2e-1",
            auth_token=settings.auth_token,
            interval=10,
            collector=lambda: HostMetrics(cpu=20.0, ram=40.0, disk=70.0),
            backoff_initial=0.01,
            sleep_fn=lambda seconds: None,
        )
        thread = threading.Thread(
            target=agent.run,
            kwargs={"stop_after_metrics": 3, "max_iterations": 2},
            name="telemetry-e2e-agent",
            daemon=True,
        )
        thread.start()

        assert await asyncio.to_thread(
            _wait, lambda: bool(store["metrics"]) and bool(store["agents"])
        )
        assert store["metrics"][0]["agent_id"] == "e2e-1"

        app = create_api_app(
            settings,
            repository_factory=lambda: StoredRepository(store, manager),
            stats_reader=lambda resolved: {
                "intensive_agents": str(manager.machine.intensive_reserved_count()),
                "queue_depth": "0",
            },
            override_publisher=lambda resolved, agent_id, payload: manager.process_override(
                payload
            ),
        )
        client = TestClient(app)

        health = await asyncio.to_thread(client.get, "/health", headers=headers)
        assert health.status_code == 200

        override = await asyncio.to_thread(
            client.post,
            "/agents/e2e-1/control",
            headers=headers,
            json={
                "state": "INTENSIVO",
                "force": True,
                "session_id": agent.state.session_id,
            },
        )
        assert override.status_code == 200
        assert override.json()["channel"] == "control_override"

        assert await asyncio.to_thread(
            _wait, lambda: agent.state.interval == settings.control.interval_intensive
        )
        assert await asyncio.to_thread(_wait, lambda: not state_q.empty())

        for _ in range(20):
            manager.drain_state_queue()
            if manager.machine.get_state("e2e-1").state == "INTENSIVO":  # type: ignore[union-attr]
                break
            await asyncio.sleep(0.05)

        assert manager.machine.get_state("e2e-1").state == "INTENSIVO"  # type: ignore[union-attr]

        metrics = await asyncio.to_thread(client.get, "/agents/e2e-1/metrics", headers=headers)
        assert metrics.status_code == 200
        assert metrics.json()[0]["cpu"] == 20.0

        agents = await asyncio.to_thread(client.get, "/agents", headers=headers)
        assert agents.status_code == 200
        assert agents.json()[0]["state"] == "INTENSIVO"

        events = await asyncio.to_thread(client.get, "/events", headers=headers)
        assert events.status_code == 200
        event_payloads = events.json()
        event_types = {event["type"] for event in event_payloads}
        assert {"connect", "control", "ack"} <= event_types
        assert any(
            event.get("detail", {}).get("reason") == "manual_override" for event in event_payloads
        )

        stats = await asyncio.to_thread(client.get, "/stats", headers=headers)
        assert stats.json()["intensive_agents"] == "1"

        await server.close()

    asyncio.run(scenario())


def test_recovery_redelivery_is_idempotent(monkeypatch: Any) -> None:
    settings = Settings(
        auth_token="tok",
        redis_url="redis://fake:6379/0",
        db_url="postgresql://fake/telemetry",
    )
    settings.control.trigger_sustain = 3
    store = _store()
    published: list[dict[str, Any]] = []
    manager = AdaptiveManager(
        settings,
        clock=lambda: 100.0,
        dispatch_event=lambda event: store["events"].append(event),
    )

    def publish(summary: dict[str, Any]) -> None:
        published.append(summary)
        manager.process_metric(summary)

    _patch_storage(monkeypatch, settings, store, publish)

    payload = {
        "v": 1,
        "type": "metric",
        "agent_id": "recover-1",
        "session_id": "sess-recover",
        "seq": 1,
        "ts": 1_700_000_000_000,
        "cpu": 95.0,
        "ram": 45.0,
        "disk": 60.0,
    }

    first = process_metric.run(payload)
    second = process_metric.run(payload)

    assert first["inserted"] is True
    assert second["inserted"] is False
    assert len(store["metrics"]) == 1
    assert len(published) == 2
    assert manager.machine.get_state("recover-1").high_streak == 2  # type: ignore[union-attr]
