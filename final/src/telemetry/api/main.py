"""API REST y dashboard (Fase 8, D12)."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

from .. import __version__
from ..config import Settings, load_settings
from ..control.manager import CONTROL_OVERRIDE_CHANNEL
from .deps import (
    get_override_publisher,
    get_repository,
    get_settings,
    get_stats,
    require_bearer_token,
)

_DASHBOARD_FALLBACK = Path(__file__).resolve().parents[3] / "dashboard"


class ControlOverrideRequest(BaseModel):
    state: Literal["NORMAL", "INTENSIVO", "normal", "intensivo"] | None = None
    target_state: Literal["NORMAL", "INTENSIVO", "normal", "intensivo"] | None = None
    interval: int | None = None
    session_id: str = ""
    force: bool = False
    command_id: str | None = None


def create_api_app(
    settings: Settings | None = None,
    *,
    repository_factory: Any | None = None,
    stats_reader: Any | None = None,
    override_publisher: Any | None = None,
) -> FastAPI:
    resolved = settings or load_settings(None)
    app = FastAPI(title="Telemetry API", version=__version__)
    app.state.settings = resolved
    if repository_factory is not None:
        app.state.repository_factory = repository_factory
    if stats_reader is not None:
        app.state.stats_reader = stats_reader
    if override_publisher is not None:
        app.state.override_publisher = override_publisher

    router = APIRouter(dependencies=[Depends(require_bearer_token)])

    @router.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @router.get("/stats")
    async def stats(stats_data: dict[str, str] = Depends(get_stats)) -> dict[str, str]:
        return stats_data

    @router.get("/agents")
    async def agents(repo: Any = Depends(get_repository)) -> list[dict[str, Any]]:
        return await run_in_threadpool(repo.list_agents)

    @router.get("/agents/{agent_id}")
    async def agent(agent_id: str, repo: Any = Depends(get_repository)) -> dict[str, Any]:
        row = await run_in_threadpool(repo.get_agent, agent_id)
        if row is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agente no encontrado")
        return row

    @router.get("/agents/{agent_id}/metrics")
    async def metrics(
        agent_id: str,
        repo: Any = Depends(get_repository),
        from_ts: datetime | None = Query(None, alias="from"),
        to_ts: datetime | None = Query(None, alias="to"),
        limit: int = Query(500, ge=1, le=1000),
    ) -> list[dict[str, Any]]:
        return await run_in_threadpool(
            repo.list_metrics,
            agent_id,
            from_ts=from_ts,
            to_ts=to_ts,
            limit=limit,
        )

    @router.get("/events")
    async def events(
        repo: Any = Depends(get_repository),
        agent_id: str | None = None,
        from_ts: datetime | None = Query(None, alias="from"),
        to_ts: datetime | None = Query(None, alias="to"),
        limit: int = Query(500, ge=1, le=1000),
    ) -> list[dict[str, Any]]:
        return await run_in_threadpool(
            repo.list_events,
            agent_id=agent_id,
            from_ts=from_ts,
            to_ts=to_ts,
            limit=limit,
        )

    @router.post("/agents/{agent_id}/control")
    async def control(
        agent_id: str,
        body: ControlOverrideRequest,
        publish: Any = Depends(get_override_publisher),
    ) -> dict[str, Any]:
        target = body.state or body.target_state
        if target is None and body.interval is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="se requiere state o interval",
            )
        payload: dict[str, Any] = {"agent_id": agent_id}
        if target is not None:
            payload["state"] = str(target).upper()
        if body.target_state is not None:
            payload["target_state"] = str(body.target_state).upper()
        if body.interval is not None:
            payload["interval"] = body.interval
        if body.session_id:
            payload["session_id"] = body.session_id
        if body.command_id:
            payload["command_id"] = body.command_id
        payload["force"] = body.force
        await publish(payload)
        return {"published": True, "channel": CONTROL_OVERRIDE_CHANNEL, "payload": payload}

    app.include_router(router)

    dashboard_dir = Path(
        os.getenv("TELEMETRY_DASHBOARD_DIR", str(_DASHBOARD_FALLBACK))
    )
    if dashboard_dir.is_dir():
        app.mount("/dashboard", StaticFiles(directory=dashboard_dir, html=True), name="dashboard")

        @app.get("/", include_in_schema=False)
        async def root() -> RedirectResponse:
            return RedirectResponse(url="/dashboard/index.html")
    else:
        @app.get("/", include_in_schema=False)
        async def root_without_dashboard() -> dict[str, str]:
            return {"detail": "dashboard no encontrado"}

    return app


app = create_api_app()


__all__ = ["ControlOverrideRequest", "app", "create_api_app"]
