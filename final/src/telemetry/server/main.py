from __future__ import annotations

import asyncio
import logging
import multiprocessing
from typing import Any

from ..config import Settings
from ..control.manager import run_manager_process
from .app import TelemetryServer

log = logging.getLogger(__name__)


async def run_server(settings: Settings, *, start_manager: bool = True) -> None:
    host, port = _split_bind(settings.bind)
    ctx = multiprocessing.get_context("spawn")
    commands_q: Any = ctx.Queue()
    state_q: Any = ctx.Queue()
    manager_proc = None

    if start_manager:
        manager_proc = ctx.Process(
            target=run_manager_process,
            args=(settings, commands_q, state_q),
            name="telemetry-manager",
            daemon=True,
        )
        manager_proc.start()
        log.info("gestor adaptativo iniciado (pid=%s)", manager_proc.pid)

    server = TelemetryServer(
        host=host,
        port=port,
        auth_token=settings.auth_token,
        redis_url=settings.redis_url,
        state_q=state_q,
    )
    await server.start(commands_q=commands_q)
    try:
        await server.serve_forever()
    except asyncio.CancelledError:
        raise
    finally:
        await server.close()
        if manager_proc is not None:
            state_q.put(None)
            manager_proc.join(timeout=2)
            if manager_proc.is_alive():
                manager_proc.terminate()
                manager_proc.join(timeout=2)


def _split_bind(bind: str) -> tuple[str, int]:
    host, port = bind.rsplit(":", 1)
    return host, int(port)
