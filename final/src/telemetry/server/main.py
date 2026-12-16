from __future__ import annotations

import asyncio
import logging

from ..config import Settings
from .app import TelemetryServer

log = logging.getLogger(__name__)


async def run_server(settings: Settings) -> None:
    host, port = _split_bind(settings.bind)
    server = TelemetryServer(host=host, port=port, auth_token=settings.auth_token, redis_url=settings.redis_url)
    await server.start(commands_q=None)
    try:
        await server.serve_forever()
    except asyncio.CancelledError:
        raise
    finally:
        await server.close()


def _split_bind(bind: str) -> tuple[str, int]:
    host, port = bind.rsplit(":", 1)
    return host, int(port)
