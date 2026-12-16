from __future__ import annotations

import asyncio
import logging
import queue
import threading
from typing import Any

log = logging.getLogger(__name__)


class CommandNotifier(threading.Thread):
    """Drena comandos desde mp.Queue/queue.Queue y los entrega al loop asyncio."""

    daemon = True

    def __init__(
        self, commands_q: Any, sessions: dict[str, Any], loop: asyncio.AbstractEventLoop
    ) -> None:
        super().__init__(name="telemetry-notifier")
        self.commands_q = commands_q
        self.sessions = sessions
        self.loop = loop
        self._stop = threading.Event()

    def stop(self) -> None:
        self._stop.set()
        try:
            self.commands_q.put_nowait(None)
        except Exception:
            pass

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                cmd = self.commands_q.get(timeout=0.2)
            except queue.Empty:
                continue
            except Exception:
                if self._stop.is_set():
                    return
                continue
            if cmd is None:
                return
            agent_id = cmd.get("agent_id")
            session = self.sessions.get(agent_id)
            if session is None:
                log.warning("notifier: agente no conectado %s", agent_id)
                continue
            try:
                self.loop.call_soon_threadsafe(asyncio.create_task, session.send_control(cmd))
            except Exception as exc:  # noqa: BLE001
                log.warning("notifier no pudo enviar control a %s: %s", agent_id, exc)
