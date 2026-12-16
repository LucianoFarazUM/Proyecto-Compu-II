from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable

from .notifier import CommandNotifier
from .publisher import Publisher
from .session import AgentSession
from .stats import ServerStats, StatsReporter

log = logging.getLogger(__name__)


class TelemetryServer:
    def __init__(
        self,
        *,
        host: str,
        port: int,
        auth_token: str,
        redis_url: str,
        metrics_maxsize: int = 1000,
        dispatch_metric: Callable[[dict[str, Any]], Any] | None = None,
        dispatch_event: Callable[[dict[str, Any]], Any] | None = None,
        dispatch_agent_state: Callable[[dict[str, Any]], Any] | None = None,
        enable_stats_reporter: bool = True,
        state_q: Any | None = None,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.auth_token = auth_token
        self.redis_url = redis_url
        self.stats = ServerStats()
        self.publisher = Publisher(
            self.stats,
            metrics_maxsize=metrics_maxsize,
            dispatch_metric=dispatch_metric,
            dispatch_event=dispatch_event,
            dispatch_agent_state=dispatch_agent_state,
        )
        self.sessions: dict[str, AgentSession] = {}
        self._server: asyncio.AbstractServer | None = None
        self._stats_reporter = (
            StatsReporter(redis_url, self.stats) if enable_stats_reporter else None
        )
        self.state_q = state_q
        self._notifier: CommandNotifier | None = None

    async def start(self, *, commands_q=None) -> None:
        self.publisher.start()
        if self._stats_reporter:
            self._stats_reporter.start()
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)
        sockets = ", ".join(str(s.getsockname()) for s in (self._server.sockets or []))
        log.info("server escuchando en %s", sockets)
        if commands_q is not None:
            self._notifier = CommandNotifier(commands_q, self.sessions, asyncio.get_running_loop())
            self._notifier.start()

    async def serve_forever(self) -> None:
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def close(self) -> None:
        if self._notifier:
            self._notifier.stop()
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        if self._stats_reporter:
            self._stats_reporter.stop()
        self.publisher.stop()
        self.publisher.join(timeout=2)
        if self._stats_reporter:
            self._stats_reporter.join(timeout=2)
        if self._notifier:
            self._notifier.join(timeout=2)

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        session = AgentSession(
            reader,
            writer,
            publisher=self.publisher,
            stats=self.stats,
            sessions=self.sessions,
            auth_token=self.auth_token,
            state_q=self.state_q,
        )
        await session.run()
