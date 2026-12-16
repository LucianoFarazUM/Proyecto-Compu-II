from __future__ import annotations

import asyncio
import json
import queue

from telemetry.server.app import TelemetryServer
from telemetry.server.publisher import Publisher
from telemetry.server.stats import ServerStats


async def _send_raw(host: str, port: int, messages: list[dict]) -> list[dict]:
    reader, writer = await asyncio.open_connection(host, port)
    for msg in messages:
        writer.write((json.dumps(msg) + "\n").encode())
        await writer.drain()
    data = await asyncio.wait_for(reader.read(4096), timeout=1)
    writer.close()
    await writer.wait_closed()
    out = []
    for line in data.decode().splitlines():
        if line.strip():
            out.append(json.loads(line))
    return out


def test_publisher_prioritizes_events_and_drops_metrics() -> None:
    stats = ServerStats()
    dispatched: list[tuple[str, dict]] = []
    pub = Publisher(
        stats,
        metrics_maxsize=1,
        dispatch_metric=lambda p: dispatched.append(("metric", p)),
        dispatch_event=lambda p: dispatched.append(("event", p)),
        dispatch_agent_state=lambda p: dispatched.append(("agent_state", p)),
    )

    assert pub.enqueue_metric({"seq": 1}) is True
    assert pub.enqueue_metric({"seq": 2}) is False  # cola llena
    pub.enqueue_event({"type": "connect"})

    pub.start()
    # esperar despacho
    for _ in range(100):
        if len(dispatched) >= 2:
            break
        import time

        time.sleep(0.01)
    pub.stop()
    pub.join(timeout=2)

    assert ("event", {"type": "connect"}) == dispatched[0]
    assert ("metric", {"seq": 1}) in dispatched
    assert stats.snapshot()["dropped_metrics_total"] == 1


def test_server_hello_metric_and_control() -> None:
    async def scenario() -> None:
        metrics = []
        events = []
        states = []
        commands: queue.Queue = queue.Queue()
        server = TelemetryServer(
            host="127.0.0.1",
            port=0,
            auth_token="tok",
            redis_url="redis://localhost:6379/0",
            enable_stats_reporter=False,
            dispatch_metric=lambda p: metrics.append(p),
            dispatch_event=lambda p: events.append(p),
            dispatch_agent_state=lambda p: states.append(p),
        )
        await server.start(commands_q=commands)
        port = server._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        hello = {"v": 1, "type": "hello", "agent_id": "a1", "session_id": "s1", "token": "tok"}
        writer.write((json.dumps(hello) + "\n").encode())
        await writer.drain()
        ack = json.loads((await asyncio.wait_for(reader.readline(), timeout=1)).decode())
        assert ack["type"] == "hello_ack"

        metric = {
            "v": 1,
            "type": "metric",
            "agent_id": "a1",
            "session_id": "s1",
            "seq": 1,
            "ts": 1,
            "cpu": 1.0,
            "ram": 2.0,
            "disk": 3.0,
        }
        writer.write((json.dumps(metric) + "\n").encode())
        await writer.drain()

        commands.put(
            {"agent_id": "a1", "command_id": "cmd1", "action": "set_interval", "interval": 1}
        )
        control = json.loads((await asyncio.wait_for(reader.readline(), timeout=1)).decode())
        assert control["type"] == "control"
        assert control["interval"] == 1

        ack_msg = {
            "v": 1,
            "type": "ack",
            "agent_id": "a1",
            "session_id": "s1",
            "command_id": "cmd1",
            "status": "applied",
        }
        writer.write((json.dumps(ack_msg) + "\n").encode())
        await writer.drain()
        await asyncio.sleep(0.1)

        writer.close()
        await writer.wait_closed()
        await asyncio.sleep(0.1)
        await server.close()

        assert any(m["seq"] == 1 for m in metrics)
        assert any(e["type"] == "connect" for e in events)
        assert any(e["type"] == "control" for e in events)
        assert any(e["type"] == "ack" and e["detail"]["status"] == "applied" for e in events)

    asyncio.run(scenario())


def test_server_rejects_bad_token() -> None:
    async def scenario() -> None:
        server = TelemetryServer(
            host="127.0.0.1",
            port=0,
            auth_token="good",
            redis_url="redis://localhost:6379/0",
            enable_stats_reporter=False,
            dispatch_metric=lambda p: None,
            dispatch_event=lambda p: None,
            dispatch_agent_state=lambda p: None,
        )
        await server.start()
        port = server._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        bad = {"v": 1, "type": "hello", "agent_id": "a1", "session_id": "s1", "token": "bad"}
        writer.write((json.dumps(bad) + "\n").encode())
        await writer.drain()
        resp = json.loads((await asyncio.wait_for(reader.readline(), timeout=1)).decode())
        assert resp["type"] == "error"
        assert resp["code"] == "invalid_token"
        writer.close()
        await writer.wait_closed()
        await server.close()

    asyncio.run(scenario())


def test_session_rate_limit_drops_metrics() -> None:
    async def scenario() -> None:
        metrics = []
        events = []
        states = []
        server = TelemetryServer(
            host="127.0.0.1",
            port=0,
            auth_token="tok",
            redis_url="redis://localhost:6379/0",
            enable_stats_reporter=False,
            dispatch_metric=lambda p: metrics.append(p),
            dispatch_event=lambda p: events.append(p),
            dispatch_agent_state=lambda p: states.append(p),
        )
        # rate limit pequeño
        await server.start()
        port = server._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        hello = {"v": 1, "type": "hello", "agent_id": "a2", "session_id": "s2", "token": "tok"}
        writer.write((json.dumps(hello) + "\n").encode())
        await writer.drain()
        await asyncio.wait_for(reader.readline(), timeout=1)
        # parchear bucket de la sesión
        session = server.sessions["a2"]
        session.bucket.tokens = 0
        session.bucket.rate = 0
        session.bucket.capacity = 0
        for seq in range(1, 4):
            metric = {
                "v": 1,
                "type": "metric",
                "agent_id": "a2",
                "session_id": "s2",
                "seq": seq,
                "ts": seq,
                "cpu": 1.0,
                "ram": 2.0,
                "disk": 3.0,
            }
            writer.write((json.dumps(metric) + "\n").encode())
        await writer.drain()
        await asyncio.sleep(0.2)
        writer.close()
        await writer.wait_closed()
        await server.close()
        assert metrics == []
        assert server.stats.snapshot()["rate_limited_total"] >= 1
        assert any(
            e["type"] == "dropped" and e["detail"]["reason"] == "rate_limited" for e in events
        )

    asyncio.run(scenario())


def test_notifier_bridge_sends_command() -> None:
    async def scenario() -> None:
        commands: queue.Queue = queue.Queue()
        metrics, events, states = [], [], []
        server = TelemetryServer(
            host="127.0.0.1",
            port=0,
            auth_token="tok",
            redis_url="redis://localhost:6379/0",
            enable_stats_reporter=False,
            dispatch_metric=lambda p: metrics.append(p),
            dispatch_event=lambda p: events.append(p),
            dispatch_agent_state=lambda p: states.append(p),
        )
        await server.start(commands_q=commands)
        port = server._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            (
                json.dumps(
                    {"v": 1, "type": "hello", "agent_id": "a3", "session_id": "s3", "token": "tok"}
                )
                + "\n"
            ).encode()
        )
        await writer.drain()
        await asyncio.wait_for(reader.readline(), timeout=1)
        commands.put(
            {"agent_id": "a3", "command_id": "c1", "action": "set_interval", "interval": 2}
        )
        msg = json.loads((await asyncio.wait_for(reader.readline(), timeout=1)).decode())
        assert msg["type"] == "control"
        assert msg["command_id"] == "c1"
        assert msg["interval"] == 2
        writer.close()
        await writer.wait_closed()
        await server.close()

    asyncio.run(scenario())


def test_control_events_route_to_state_queue_when_manager_is_wired() -> None:
    async def scenario() -> None:
        commands: queue.Queue = queue.Queue()
        states: queue.Queue = queue.Queue()
        events: list[dict] = []
        server = TelemetryServer(
            host="127.0.0.1",
            port=0,
            auth_token="tok",
            redis_url="redis://localhost:6379/0",
            enable_stats_reporter=False,
            dispatch_metric=lambda p: None,
            dispatch_event=lambda p: events.append(p),
            dispatch_agent_state=lambda p: None,
            state_q=states,
        )
        await server.start(commands_q=commands)
        port = server._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            (
                json.dumps(
                    {"v": 1, "type": "hello", "agent_id": "a4", "session_id": "s4", "token": "tok"}
                )
                + "\n"
            ).encode()
        )
        await writer.drain()
        await asyncio.wait_for(reader.readline(), timeout=1)

        commands.put(
            {"agent_id": "a4", "command_id": "c4", "action": "set_interval", "interval": 1}
        )
        await asyncio.wait_for(reader.readline(), timeout=1)
        writer.write(
            (
                json.dumps(
                    {
                        "v": 1,
                        "type": "ack",
                        "agent_id": "a4",
                        "session_id": "s4",
                        "command_id": "c4",
                        "status": "applied",
                    }
                )
                + "\n"
            ).encode()
        )
        await writer.drain()
        await asyncio.sleep(0.1)

        routed = []
        while not states.empty():
            routed.append(states.get_nowait())
        assert {event["type"] for event in routed} == {"control", "ack"}
        assert all(event["type"] not in {"control", "ack"} for event in events)

        writer.close()
        await writer.wait_closed()
        await server.close()

    asyncio.run(scenario())


def test_publisher_survives_dispatch_errors() -> None:
    stats = ServerStats()
    events = []
    pub = Publisher(
        stats,
        metrics_maxsize=10,
        dispatch_metric=lambda p: (_ for _ in ()).throw(RuntimeError("boom")),
        dispatch_event=lambda p: events.append(p),
        dispatch_agent_state=lambda p: None,
    )
    pub.enqueue_metric({"seq": 1})
    pub.enqueue_event({"type": "connect"})
    pub.start()
    import time

    for _ in range(100):
        if events:
            break
        time.sleep(0.01)
    pub.stop()
    pub.join(timeout=2)
    assert events == [{"type": "connect"}]
