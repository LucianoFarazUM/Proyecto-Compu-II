"""Dependencias de la API: auth, repositorio y acceso a Redis (Fase 8)."""

from __future__ import annotations

import hmac
import json
import logging
from collections.abc import Iterator
from typing import Any

import redis
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.concurrency import run_in_threadpool

from ..config import Settings
from ..persistence import Repository, connect
from ..server.stats import STATS_HASH_KEY

log = logging.getLogger(__name__)

_bearer = HTTPBearer(auto_error=False)


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


async def require_bearer_token(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> str:
    settings = get_settings(request)
    if not settings.auth_token or credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Bearer token requerido",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if not hmac.compare_digest(credentials.credentials, settings.auth_token):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Bearer token inválido",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return credentials.credentials


def get_repository(request: Request) -> Iterator[Repository]:
    settings = get_settings(request)
    factory = getattr(request.app.state, "repository_factory", None)
    if factory is not None:
        yield factory()
        return

    conn = connect(settings.db_url, autocommit=True)
    try:
        yield Repository(conn)
    finally:
        conn.close()


def read_stats(settings: Settings) -> dict[str, str]:
    client = redis.Redis.from_url(settings.redis_url)
    try:
        raw = client.hgetall(STATS_HASH_KEY)
    finally:
        client.close()
    return {
        (key.decode() if isinstance(key, bytes) else str(key)): (
            value.decode() if isinstance(value, bytes) else str(value)
        )
        for key, value in raw.items()
    }


async def get_stats(request: Request) -> dict[str, str]:
    settings = get_settings(request)
    reader = getattr(request.app.state, "stats_reader", read_stats)
    return await run_in_threadpool(reader, settings)


def publish_control_override(settings: Settings, agent_id: str, payload: dict[str, Any]) -> None:
    from ..control.manager import CONTROL_OVERRIDE_CHANNEL

    client = redis.Redis.from_url(settings.redis_url)
    try:
        client.publish(CONTROL_OVERRIDE_CHANNEL, json.dumps(payload, separators=(",", ":")))
    finally:
        client.close()


async def get_override_publisher(request: Request) -> Any:
    settings = get_settings(request)
    publisher = getattr(request.app.state, "override_publisher", publish_control_override)

    async def publish(payload: dict[str, Any]) -> None:
        await run_in_threadpool(publisher, settings, agent_id_from(payload), payload)

    return publish


def agent_id_from(payload: dict[str, Any]) -> str:
    return str(payload.get("agent_id", ""))
