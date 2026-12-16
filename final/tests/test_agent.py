"""Pruebas de Fase 5: collector y cliente del agente."""

from __future__ import annotations

import socket
import threading
import time

from telemetry.agent.client import AgentClient, _jittered_backoff, _split_host_port
from telemetry.agent.collector import HostMetrics, collect_metrics
from telemetry.protocol import Framer, encode


def test_collect_metrics_uses_psutil(monkeypatch) -> None:
    class VM:
        percent = 55.5

    class DU:
        percent = 88.8

    monkeypatch.setattr("telemetry.agent.collector.psutil.cpu_percent", lambda interval=None: 12.3)
    monkeypatch.setattr("telemetry.agent.collector.psutil.virtual_memory", lambda: VM())
    monkeypatch.setattr("telemetry.agent.collector.psutil.disk_usage", lambda path: DU())

    m = collect_metrics(disk_path="/")
    assert m == HostMetrics(cpu=12.3, ram=55.5, disk=88.8)


def test_split_host_port() -> None:
    assert _split_host_port("127.0.0.1:9000") == ("127.0.0.1", "9000")


def test_jittered_backoff_bounds() -> None:
    for _ in range(50):
        v = _jittered_backoff(4.0, 30.0)
        assert 2.0 <= v <= 4.0


class FakeServer:
    def __init__(self) -> None:
        self.received: list[dict] = []
        self.connections = 0
        self._sock = socket.socket()
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(5)
        self.port = self._sock.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._controls: list[dict] = []

    def start(self) -> None:
        self._thread.start()

    def queue_control(self, msg: dict) -> None:
        self._controls.append(msg)

    def _loop(self) -> None:
        self._sock.settimeout(0.2)
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    return
                raise
            self.connections += 1
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket) -> None:
        framer = Framer()
        with conn:
            conn.settimeout(0.2)
            while not self._stop.is_set():
                # send queued controls
                while self._controls:
                    conn.sendall(encode(self._controls.pop(0)))
                try:
                    data = conn.recv(4096)
                except socket.timeout:
                    continue
                if not data:
                    return
                for msg in framer.feed(data):
                    self.received.append(msg)
                    if msg.get("type") == "hello":
                        conn.sendall(
                            encode(
                                {
                                    "v": 1,
                                    "type": "hello_ack",
                                    "agent_id": msg["agent_id"],
                                    "session_id": msg["session_id"],
                                }
                            )
                        )
                    # after first metric, send control once
                    if msg.get("type") == "metric" and not any(
                        m.get("type") == "control_sent" for m in self.received
                    ):
                        control = {
                            "v": 1,
                            "type": "control",
                            "agent_id": msg["agent_id"],
                            "session_id": msg["session_id"],
                            "command_id": "cmd-1",
                            "action": "set_interval",
                            "interval": 1,
                        }
                        conn.sendall(encode(control))
                        self.received.append({"type": "control_sent"})

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=1)


def test_agent_sends_hello_metric_and_ack(monkeypatch) -> None:
    server = FakeServer()
    server.start()
    metrics = iter(
        [
            HostMetrics(cpu=10.0, ram=20.0, disk=30.0),
            HostMetrics(cpu=11.0, ram=21.0, disk=31.0),
            HostMetrics(cpu=12.0, ram=22.0, disk=32.0),
        ]
    )

    client = AgentClient(
        server_host="127.0.0.1",
        server_port=server.port,
        agent_id="host-test",
        auth_token="tok",
        interval=1,
        heartbeat_interval=10,
        session_id="sess-test",
        collector=lambda: next(metrics),
        backoff_initial=0.01,
        backoff_max=0.02,
    )

    t = threading.Thread(
        target=lambda: client.run(max_iterations=20, stop_after_metrics=2), daemon=True
    )
    t.start()
    deadline = time.time() + 3
    while time.time() < deadline:
        if any(m.get("type") == "ack" and m.get("command_id") == "cmd-1" for m in server.received):
            break
        time.sleep(0.05)
    # allow second metric to be sent after interval changed
    time.sleep(0.2)
    server.close()
    t.join(timeout=2)

    types = [m.get("type") for m in server.received]
    assert "hello" in types
    assert "metric" in types
    acks = [m for m in server.received if m.get("type") == "ack"]
    assert any(a["status"] == "applied" and a["command_id"] == "cmd-1" for a in acks)
    assert client.state.interval == 1
    hello = next(m for m in server.received if m["type"] == "hello")
    assert hello["session_id"] == "sess-test"
    assert hello["agent_id"] == "host-test"


def test_agent_keeps_seq_across_reconnect(monkeypatch) -> None:
    # server that drops after first metric, then accepts again
    received: list[dict] = []
    conns = {"n": 0}
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(5)
    port = sock.getsockname()[1]
    stop = threading.Event()

    def loop():
        sock.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if stop.is_set():
                    return
                raise
            conns["n"] += 1
            threading.Thread(target=handle, args=(conn, conns["n"]), daemon=True).start()

    def handle(conn, n):
        framer = Framer()
        with conn:
            conn.settimeout(0.2)
            while not stop.is_set():
                try:
                    data = conn.recv(4096)
                except socket.timeout:
                    continue
                if not data:
                    return
                for msg in framer.feed(data):
                    received.append(msg)
                    if msg.get("type") == "hello":
                        conn.sendall(
                            encode(
                                {
                                    "v": 1,
                                    "type": "hello_ack",
                                    "agent_id": msg["agent_id"],
                                    "session_id": msg["session_id"],
                                }
                            )
                        )
                    if msg.get("type") == "metric" and n == 1:
                        return  # drop connection

    threading.Thread(target=loop, daemon=True).start()

    metrics = iter(
        [
            HostMetrics(cpu=1.0, ram=2.0, disk=3.0),
            HostMetrics(cpu=4.0, ram=5.0, disk=6.0),
        ]
    )
    client = AgentClient(
        server_host="127.0.0.1",
        server_port=port,
        agent_id="host-r",
        auth_token="tok",
        interval=1,
        heartbeat_interval=10,
        session_id="sess-r",
        collector=lambda: next(metrics, HostMetrics(7.0, 8.0, 9.0)),
        backoff_initial=0.01,
        backoff_max=0.02,
    )

    t = threading.Thread(
        target=lambda: client.run(max_iterations=30, stop_after_metrics=2), daemon=True
    )
    t.start()
    deadline = time.time() + 4
    while time.time() < deadline:
        metric_msgs = [m for m in received if m.get("type") == "metric"]
        if len(metric_msgs) >= 2:
            break
        time.sleep(0.05)
    stop.set()
    try:
        sock.close()
    except OSError:
        pass
    t.join(timeout=2)

    metric_msgs = [m for m in received if m.get("type") == "metric"]
    assert len(metric_msgs) >= 2
    assert metric_msgs[0]["session_id"] == "sess-r"
    assert metric_msgs[1]["session_id"] == "sess-r"
    assert metric_msgs[1]["seq"] == metric_msgs[0]["seq"] + 1
    assert conns["n"] >= 2
