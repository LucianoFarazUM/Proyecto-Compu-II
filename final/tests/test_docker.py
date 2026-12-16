from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_compose_defines_required_services_and_healthchecks() -> None:
    text = (ROOT / "docker" / "docker-compose.yml").read_text(encoding="utf-8")

    for service in ("postgres", "redis", "server", "worker", "api", "agent"):
        assert f"  {service}:" in text
    assert "profiles: [\"demo\"]" in text
    assert "pgdata:/var/lib/postgresql/data" in text
    assert "condition: service_healthy" in text
    assert "redis-cli" in text
    assert "pg_isready" in text


def test_dockerfile_uses_non_root_user_and_dashboard() -> None:
    text = (ROOT / "docker" / "Dockerfile").read_text(encoding="utf-8")

    assert "FROM python:3.11-slim" in text
    assert "COPY dashboard ./dashboard" in text
    assert "USER appuser" in text
    assert "ENTRYPOINT [\"telemetry\"]" in text


def test_demo_scripts_are_present_and_executable() -> None:
    for name in ("demo_basic.sh", "demo_recovery.sh"):
        script = ROOT / "scripts" / name
        assert script.is_file()
        assert os.access(script, os.X_OK)
        assert "docker compose" in script.read_text(encoding="utf-8")
