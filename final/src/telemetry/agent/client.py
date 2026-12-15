"""Cliente TCP del agente (Fase 5, D4/D5/D13).

Mantiene una conexión persistente, envía hello/metrics/heartbeats y aplica
comandos de control. La sesión (session_id) vive todo el proceso; seq nunca se
reinicia en reconexiones TCP.
"""

from __future__ import annotations

import logging
import random
import selectors
import socket
import time
import uuid
from dataclasses import dataclass
from typing import Callable

from ..protocol import Framer, ProtocolError, encode, validate_message
from .collector import HostMetrics, collect_metrics

log = logging.getLogger(__name__)


@dataclass(slots=True)
class AgentState:
    agent_id: str
    session_id: str
    seq: int = 0
    interval: int = 10

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq


class AgentClient:
    def __init__(
        self,
        *,
        server_host: str,
        server_port: int,
        agent_id: str,
        auth_token: str,
        interval: int = 10,
        heartbeat_interval: float | None = None,
        session_id: str | None = None,
        collector: Callable[[], HostMetrics] = collect_metrics,
        connect_timeout: float = 5.0,
        io_timeout: float = 1.0,
        backoff_initial: float = 1.0,
        backoff_max: float = 30.0,
        time_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.server_host = server_host
        self.server_port = int(server_port)
        self.collector = collector
        self.connect_timeout = connect_timeout
        self.io_timeout = io_timeout
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self._time = time_fn
        self._sleep = sleep_fn
        self.state = AgentState(
            agent_id=agent_id,
            session_id=session_id or str(uuid.uuid4()),
            interval=max(1, int(interval)),
        )
        self.auth_token = auth_token
        self.heartbeat_interval = (
            float(heartbeat_interval)
            if heartbeat_interval is not None
            else float(max(1, min(self.state.interval, 5)))
        )

    @classmethod
    def from_server_address(cls, server: str, **kwargs):  # type: ignore[no-untyped-def]
        host, port_text = _split_host_port(server)
        return cls(server_host=host, server_port=int(port_text), **kwargs)

    def run(self, *, max_iterations: int | None = None, stop_after_metrics: int | None = None) -> None:
        """Loop principal con reconexión y backoff+jitter."""
        backoff = self.backoff_initial
        metrics_sent = 0
        iterations = 0
        while True:
            iterations += 1
            if max_iterations is not None and iterations > max_iterations:
                return
            try:
                sent = self._run_connection(stop_after_metrics=stop_after_metrics)
                metrics_sent += sent
                if stop_after_metrics is not None and metrics_sent >= stop_after_metrics:
                    return
                backoff = self.backoff_initial
            except (OSError, ProtocolError) as exc:
                log.warning("conexión agente falló: %s", exc)
            delay = _jittered_backoff(backoff, self.backoff_max)
            log.info("reconectando en %.2fs", delay)
            self._sleep(delay)
            backoff = min(backoff * 2, self.backoff_max)

    def _run_connection(self, *, stop_after_metrics: int | None = None) -> int:
        addr = (self.server_host, self.server_port)
        log.info("conectando a %s:%s", *addr)
        sock = socket.create_connection(addr, timeout=self.connect_timeout)
        sock.settimeout(self.io_timeout)
        framer = Framer()
        metrics_sent = 0
        next_metric_at = self._time()
        last_sent_at = self._time()
        try:
            self._send(sock, self._build_hello())
            last_sent_at = self._time()
            while True:
                now = self._time()
                if now >= next_metric_at:
                    self._send_metric(sock)
                    metrics_sent += 1
                    last_sent_at = self._time()
                    next_metric_at = self._time() + self.state.interval
                    if stop_after_metrics is not None and metrics_sent >= stop_after_metrics:
                        return metrics_sent
                    continue

                if now - last_sent_at >= self.heartbeat_interval:
                    self._send_heartbeat(sock)
                    last_sent_at = self._time()

                timeout = min(self.io_timeout, max(0.0, next_metric_at - self._time()))
                if timeout > 0:
                    self._read_available(sock, framer, timeout=timeout)
        finally:
            try:
                sock.close()
            except OSError:
                pass
        return metrics_sent

    def _read_available(self, sock: socket.socket, framer: Framer, *, timeout: float) -> None:
        sock.settimeout(timeout)
        try:
            data = sock.recv(4096)
        except socket.timeout:
            return
        if data == b"":
            raise ConnectionError("servidor cerró la conexión")
        for message in framer.feed(data):
            self._handle_message(sock, message)

    def _handle_message(self, sock: socket.socket, message: dict) -> None:
        msg_type = message.get("type")
        if msg_type == "control":
            self._handle_control(sock, message)
        elif msg_type == "hello_ack":
            log.info("hello_ack recibido para agent_id=%s", self.state.agent_id)
        elif msg_type == "error":
            log.warning("error del servidor: %s", message)
        # otros mensajes se ignoran por ahora

    def _handle_control(self, sock: socket.socket, message: dict) -> None:
        command_id = str(message.get("command_id", ""))
        action = message.get("action")
        interval = message.get("interval")
        status = "rejected"
        reason = None
        if action == "set_interval" and isinstance(interval, int) and interval > 0:
            self.state.interval = interval
            self.heartbeat_interval = float(max(1, min(self.state.interval, 5)))
            status = "applied"
            log.info("control aplicado: interval=%ss command_id=%s", interval, command_id)
        else:
            reason = "invalid_control"
            log.warning("control rechazado: %s", message)

        ack = {
            "v": 1,
            "type": "ack",
            "agent_id": self.state.agent_id,
            "session_id": self.state.session_id,
            "command_id": command_id,
            "status": status,
        }
        if reason:
            ack["reason"] = reason
        self._send(sock, ack)

    def _send_metric(self, sock: socket.socket) -> None:
        metrics = self.collector()
        message = {
            "v": 1,
            "type": "metric",
            "agent_id": self.state.agent_id,
            "session_id": self.state.session_id,
            "seq": self.state.next_seq(),
            "ts": int(time.time() * 1000),
            "cpu": metrics.cpu,
            "ram": metrics.ram,
            "disk": metrics.disk,
        }
        self._send(sock, message)

    def _send_heartbeat(self, sock: socket.socket) -> None:
        message = {
            "v": 1,
            "type": "heartbeat",
            "agent_id": self.state.agent_id,
            "session_id": self.state.session_id,
            "seq": self.state.next_seq(),
            "ts": int(time.time() * 1000),
        }
        self._send(sock, message)

    def _build_hello(self) -> dict:
        return {
            "v": 1,
            "type": "hello",
            "agent_id": self.state.agent_id,
            "session_id": self.state.session_id,
            "token": self.auth_token,
        }

    def _send(self, sock: socket.socket, message: dict) -> None:
        validate_message(message)
        sock.sendall(encode(message))


def _jittered_backoff(backoff: float, maximum: float) -> float:
    base = min(max(0.0, backoff), maximum)
    # jitter completo en [base/2, base] para evitar tormenta de reconexiones
    low = base / 2 if base > 0 else 0.0
    return random.uniform(low, base) if base > 0 else 0.0


def _split_host_port(server: str) -> tuple[str, str]:
    if not server or ":" not in server:
        raise ValueError("server debe tener formato host:port")
    host, port = server.rsplit(":", 1)
    host = host.strip() or "127.0.0.1"
    return host, port
