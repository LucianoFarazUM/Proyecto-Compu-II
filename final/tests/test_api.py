from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from telemetry.api.main import create_api_app
from telemetry.config import Settings


class FakeRepository:
    def __init__(self) -> None:
        self.metric_calls: list[dict[str, Any]] = []
        self.event_calls: list[dict[str, Any]] = []

    def list_agents(self) -> list[dict[str, Any]]:
        return [{"agent_id": "a1", "state": "NORMAL", "current_interval": 10}]

    def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        if agent_id != "a1":
            return None
        return {"agent_id": "a1", "state": "NORMAL", "current_interval": 10}

    def list_metrics(
        self,
        agent_id: str,
        *,
        from_ts: Any = None,
        to_ts: Any = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        self.metric_calls.append(
            {"agent_id": agent_id, "from": from_ts, "to": to_ts, "limit": limit}
        )
        return [{"agent_id": agent_id, "cpu": 95.0, "ram": 40.0, "disk": 70.0}]

    def list_events(
        self,
        *,
        agent_id: str | None = None,
        from_ts: Any = None,
        to_ts: Any = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        self.event_calls.append(
            {"agent_id": agent_id, "from": from_ts, "to": to_ts, "limit": limit}
        )
        return [{"type": "control", "agent_id": agent_id, "detail": {"interval": 1}}]


def _client() -> tuple[TestClient, FakeRepository, list[dict[str, Any]]]:
    repo = FakeRepository()
    published: list[dict[str, Any]] = []
    settings = Settings(auth_token="tok", redis_url="redis://redis:6379/0")
    app = create_api_app(
        settings,
        repository_factory=lambda: repo,
        stats_reader=lambda resolved: {"intensive_agents": "2", "queue_depth": "7"},
        override_publisher=lambda resolved, agent_id, payload: published.append(payload),
    )
    return TestClient(app), repo, published


def test_api_requires_valid_bearer_token() -> None:
    client, _, _ = _client()

    assert client.get("/health").status_code == 401
    assert client.get("/health", headers={"Authorization": "Bearer bad"}).status_code == 401

    response = client.get("/health", headers={"Authorization": "Bearer tok"})
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "version": "0.1.0"}


def test_api_agents_and_unknown_agent() -> None:
    client, _, _ = _client()
    headers = {"Authorization": "Bearer tok"}

    listed = client.get("/agents", headers=headers)
    assert listed.status_code == 200
    assert listed.json()[0]["agent_id"] == "a1"

    found = client.get("/agents/a1", headers=headers)
    assert found.status_code == 200
    assert client.get("/agents/missing", headers=headers).status_code == 404


def test_api_metrics_events_and_stats_use_query_parameters() -> None:
    client, repo, _ = _client()
    headers = {"Authorization": "Bearer tok"}

    metrics = client.get(
        "/agents/a1/metrics?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z&limit=25",
        headers=headers,
    )
    assert metrics.status_code == 200
    assert metrics.json()[0]["cpu"] == 95.0
    assert repo.metric_calls[-1]["agent_id"] == "a1"
    assert repo.metric_calls[-1]["limit"] == 25
    assert repo.metric_calls[-1]["from"].year == 2026

    events = client.get("/events?agent_id=a1&limit=10", headers=headers)
    assert events.status_code == 200
    assert events.json()[0]["type"] == "control"
    assert repo.event_calls[-1]["agent_id"] == "a1"
    assert repo.event_calls[-1]["limit"] == 10

    stats = client.get("/stats", headers=headers)
    assert stats.status_code == 200
    assert stats.json() == {"intensive_agents": "2", "queue_depth": "7"}


def test_api_control_override_publishes_to_redis() -> None:
    client, _, published = _client()
    headers = {"Authorization": "Bearer tok"}

    response = client.post(
        "/agents/a1/control",
        headers=headers,
        json={"state": "intensivo", "force": True, "session_id": "s1"},
    )
    assert response.status_code == 200
    assert response.json()["channel"] == "control_override"
    assert published[-1] == {
        "agent_id": "a1",
        "state": "INTENSIVO",
        "session_id": "s1",
        "force": True,
    }

    invalid = client.post("/agents/a1/control", headers=headers, json={})
    assert invalid.status_code == 422


def test_dashboard_is_public_and_uses_session_storage() -> None:
    client, _, _ = _client()

    index = client.get("/dashboard/index.html")
    assert index.status_code == 200
    assert 'id="token"' in index.text
    assert 'id="override-form"' in index.text

    script = client.get("/dashboard/app.js")
    assert script.status_code == 200
    assert "sessionStorage" in script.text
    assert "authHeaders" in script.text
    assert "Bearer" in script.text

    redirect = client.get("/", follow_redirects=False)
    assert redirect.status_code in {302, 307}
    assert redirect.headers["location"] == "/dashboard/index.html"
