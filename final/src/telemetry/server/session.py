from __future__ import annotations

import asyncio
import hmac
import logging
import time
from typing import Any

from ..protocol import MAX_LINE_BYTES, Framer, ProtocolError, encode, validate_message
from .publisher import Publisher
from .stats import ServerStats

log = logging.getLogger(__name__)


class TokenBucket:
    def __init__(self, rate_per_sec: float, capacity: int) -> None:
        self.rate = float(rate_per_sec)
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.last = time.monotonic()

    def allow(self) -> bool:
        now = time.monotonic()
        elapsed = now - self.last
        self.last = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True
        return False


class AgentSession:
    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        publisher: Publisher,
        stats: ServerStats,
        sessions: dict[str, "AgentSession"],
        auth_token: str,
        max_line_bytes: int = MAX_LINE_BYTES,
        rate_limit_per_sec: float = 20.0,
        rate_burst: int = 40,
        read_timeout: float = 60.0,
        state_q: Any | None = None,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.publisher = publisher
        self.stats = stats
        self.sessions = sessions
        self.auth_token = auth_token
        self.framer = Framer(max_line_bytes=max_line_bytes)
        self.bucket = TokenBucket(rate_limit_per_sec, rate_burst)
        self.read_timeout = read_timeout
        self.state_q = state_q
        self.agent_id: str | None = None
        self.session_id: str | None = None
        self.peer = writer.get_extra_info("peername")
        self._pending_controls: dict[str, float] = {}

    async def run(self) -> None:
        try:
            await self._loop()
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.TimeoutError):
            pass
        except Exception as exc:  # noqa: BLE001
            log.warning("sesión terminó con error %s: %s", self.peer, exc)
        finally:
            await self._cleanup()

    async def _loop(self) -> None:
        while True:
            try:
                data = await asyncio.wait_for(self.reader.read(4096), timeout=self.read_timeout)
            except asyncio.TimeoutError:
                # sin datos en read_timeout: cerrar; heartbeat esperado del agente
                log.info("timeout de lectura para %s", self.peer)
                return
            if not data:
                return
            try:
                messages = self.framer.feed(data)
            except ProtocolError as exc:
                await self._send(exc.to_message())
                return
            for message in messages:
                await self._handle_message(message)

    async def _handle_message(self, message: dict[str, Any]) -> None:
        try:
            validate_message(message)
        except ProtocolError as exc:
            await self._send(exc.to_message())
            return

        msg_type = message["type"]
        if msg_type == "hello":
            await self._handle_hello(message)
            return

        if self.agent_id is None:
            await self._send(ProtocolError("unauthorized", "hello requerido").to_message())
            return
        if message.get("agent_id") != self.agent_id or message.get("session_id") != self.session_id:
            await self._send(
                ProtocolError("invalid_session", "agent_id/session_id no coinciden").to_message()
            )
            return

        if msg_type == "metric":
            await self._handle_metric(message)
        elif msg_type == "heartbeat":
            await self._handle_heartbeat(message)
        elif msg_type == "ack":
            self._handle_ack(message)
        elif msg_type == "error":
            log.warning("error reportado por agente %s: %s", self.agent_id, message)
        else:
            await self._send(
                ProtocolError(
                    "invalid_direction", f"tipo no esperado: {msg_type}", field="type"
                ).to_message()
            )

    async def _handle_hello(self, message: dict[str, Any]) -> None:
        token = str(message.get("token", ""))
        if self.auth_token and not hmac.compare_digest(token, self.auth_token):
            await self._send(
                ProtocolError("invalid_token", "token inválido", field="token").to_message()
            )
            raise ConnectionError("token inválido")
        self.agent_id = str(message["agent_id"])
        self.session_id = str(message["session_id"])
        self.sessions[self.agent_id] = self
        now_ms = int(time.time() * 1000)
        self.publisher.enqueue_event(
            {
                "type": "connect",
                "agent_id": self.agent_id,
                "ts": now_ms,
                "detail": {"session_id": self.session_id, "peer": str(self.peer)},
            }
        )
        self.publisher.enqueue_agent_state(
            {
                "agent_id": self.agent_id,
                "state": "alive",
                "last_seen_ts": now_ms / 1000,
                "last_seq": 0,
            }
        )
        await self._send(
            {"v": 1, "type": "hello_ack", "agent_id": self.agent_id, "session_id": self.session_id}
        )

    async def _handle_metric(self, message: dict[str, Any]) -> None:
        if not self.bucket.allow():
            self.stats.inc_rate_limited()
            self.publisher.enqueue_event(
                {
                    "type": "dropped",
                    "agent_id": self.agent_id,
                    "ts": int(time.time() * 1000),
                    "detail": {"reason": "rate_limited", "seq": message.get("seq")},
                }
            )
            return
        ok = self.publisher.enqueue_metric(message)
        if not ok:
            self.publisher.enqueue_event(
                {
                    "type": "dropped",
                    "agent_id": self.agent_id,
                    "ts": int(time.time() * 1000),
                    "detail": {"reason": "queue_full", "seq": message.get("seq")},
                }
            )
        self.publisher.enqueue_agent_state(
            {
                "agent_id": self.agent_id,
                "state": "alive",
                "last_seen_ts": time.time(),
                "last_seq": message.get("seq"),
            }
        )

    async def _handle_heartbeat(self, message: dict[str, Any]) -> None:
        # Liveness en RAM; persistimos estado throttled por simplicidad en esta fase.
        self.publisher.enqueue_agent_state(
            {
                "agent_id": self.agent_id,
                "state": "alive",
                "last_seen_ts": time.time(),
                "last_seq": message.get("seq"),
            }
        )

    def _handle_ack(self, message: dict[str, Any]) -> None:
        command_id = str(message.get("command_id", ""))
        self._pending_controls.pop(command_id, None)
        event = {
            "type": "ack",
            "agent_id": self.agent_id,
            "ts": int(time.time() * 1000),
            "detail": {
                "command_id": command_id,
                "status": message.get("status"),
                "reason": message.get("reason"),
            },
        }
        self._persist_control_event(event)

    async def send_control(self, command: dict[str, Any]) -> None:
        if self.agent_id is None or self.session_id is None:
            return
        command_id = str(command.get("command_id", ""))
        msg = {
            "v": 1,
            "type": "control",
            "agent_id": self.agent_id,
            "session_id": self.session_id,
            "command_id": command_id,
            "action": command.get("action", "set_interval"),
            "interval": int(command.get("interval", 10)),
        }
        await self._send(msg)
        self._pending_controls[command_id] = time.monotonic()
        self._persist_control_event(
            {
                "type": "control",
                "agent_id": self.agent_id,
                "ts": int(time.time() * 1000),
                "detail": {
                    "command_id": command_id,
                    "interval": msg["interval"],
                    "action": msg["action"],
                },
            }
        )
        # timeout simple: si no llega ack, publicar timeout (no bloquea loop)
        asyncio.get_running_loop().call_later(5.0, self._emit_timeout_if_pending, command_id)

    def _emit_timeout_if_pending(self, command_id: str) -> None:
        if command_id not in self._pending_controls:
            return
        self._pending_controls.pop(command_id, None)
        event = {
            "type": "timeout",
            "agent_id": self.agent_id,
            "ts": int(time.time() * 1000),
            "detail": {"command_id": command_id},
        }
        self._persist_control_event(event)

    def _maybe_enqueue_agent_state(self, *, last_seq: Any, force: bool) -> None:
        now = time.monotonic()
        if not force and (now - self._last_state_persist_ts) < 5.0:
            return
        self._enqueue_agent_state(last_seen_ts=time.time(), last_seq=last_seq)

    def _enqueue_agent_state(
        self, *, last_seen_ts: float, last_seq: Any, state: str = "alive"
    ) -> None:
        self._last_state_persist_ts = time.monotonic()
        payload: dict[str, Any] = {
            "agent_id": self.agent_id,
            "state": state,
            "last_seen_ts": last_seen_ts,
        }
        if last_seq is not None:
            payload["last_seq"] = last_seq
        self.publisher.enqueue_agent_state(payload)

    def _persist_control_event(self, event: dict[str, Any]) -> None:
        if self.state_q is not None:
            self._notify_state(event)
            return
        self.publisher.enqueue_event(event)

    def _notify_state(self, event: dict[str, Any]) -> None:
        if self.state_q is None:
            return
        try:
            self.state_q.put_nowait(event)
        except Exception:
            log.warning("no se pudo publicar estado de control en state_q")

    async def _send(self, message: dict[str, Any]) -> None:
        self.writer.write(encode(message))
        await self.writer.drain()

    async def _cleanup(self) -> None:
        if self.agent_id and self.sessions.get(self.agent_id) is self:
            self.sessions.pop(self.agent_id, None)
            self.publisher.enqueue_event(
                {
                    "type": "disconnect",
                    "agent_id": self.agent_id,
                    "ts": int(time.time() * 1000),
                    "detail": {"session_id": self.session_id},
                }
            )
            self.publisher.enqueue_agent_state(
                {
                    "agent_id": self.agent_id,
                    "state": "dead",
                    "last_seen_ts": time.time(),
                }
            )
        try:
            self.writer.close()
            await self.writer.wait_closed()
        except Exception:
            pass
