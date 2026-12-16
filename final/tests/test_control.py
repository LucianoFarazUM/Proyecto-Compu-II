from __future__ import annotations

import json
import queue
from typing import Any

from telemetry.config import ControlSettings, Settings
from telemetry.control.manager import (
    CONTROL_OVERRIDE_CHANNEL,
    STATS_HASH_KEY,
    AdaptiveManager,
)
from telemetry.control.state import INTENSIVO, NORMAL, AdaptiveStateMachine


def _settings(**overrides: Any) -> Settings:
    settings = Settings()
    control: ControlSettings = settings.control
    for name, value in overrides.items():
        setattr(control, name, value)
    return settings


def _metric(agent_id: str, session_id: str, seq: int, cpu: float) -> dict[str, Any]:
    return {
        "agent_id": agent_id,
        "session_id": session_id,
        "seq": seq,
        "cpu": cpu,
        "ram": 40.0,
        "disk": 70.0,
    }


def _ack_event(agent_id: str, command_id: str, status: str = "applied") -> dict[str, Any]:
    return {
        "type": "ack",
        "agent_id": agent_id,
        "ts": 1,
        "detail": {"command_id": command_id, "status": status},
    }


class FakeStatsClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []

    def hset(self, key: str, *, mapping: dict[str, str]) -> int:
        self.calls.append((key, mapping))
        return 1


def test_state_machine_escalates_and_recovers_with_hysteresis() -> None:
    machine = AdaptiveStateMachine(
        _settings(
            trigger_sustain=2,
            recover_sustain=2,
            min_dwell=0,
            max_intensive_agents=2,
        ).control,
        clock=lambda: 0.0,
    )

    first = machine.observe(_metric("a1", "s1", 1, 95.0), now=0.0)
    assert [d.kind for d in first] == ["threshold"]

    second = machine.observe(_metric("a1", "s1", 2, 95.0), now=1.0)
    control = [d for d in second if d.kind == "control"]
    assert len(control) == 1
    assert control[0].state == INTENSIVO
    assert control[0].interval == 1

    machine.on_control_result("a1", control[0].command_id or "", "applied", now=2.0)
    assert machine.get_state("a1").state == INTENSIVO

    middle = machine.observe(_metric("a1", "s1", 3, 80.0), now=3.0)
    assert middle == []

    low_first = machine.observe(_metric("a1", "s1", 4, 70.0), now=4.0)
    assert [d.kind for d in low_first] == ["threshold"]

    low_second = machine.observe(_metric("a1", "s1", 5, 70.0), now=5.0)
    recover = [d for d in low_second if d.kind == "control"]
    assert len(recover) == 1
    assert recover[0].state == NORMAL
    assert recover[0].interval == 10

    machine.on_control_result("a1", recover[0].command_id or "", "applied", now=6.0)
    assert machine.get_state("a1").state == NORMAL


def test_state_machine_respects_min_dwell() -> None:
    machine = AdaptiveStateMachine(
        _settings(trigger_sustain=1, recover_sustain=1, min_dwell=0).control,
        clock=lambda: 0.0,
    )

    up = machine.observe(_metric("a1", "s1", 1, 95.0), now=0.0)
    command_id = next(d.command_id for d in up if d.kind == "control")
    machine.on_control_result("a1", command_id or "", "applied", now=0.0)
    machine.settings.min_dwell = 10

    early = machine.observe(_metric("a1", "s1", 2, 70.0), now=2.0)
    assert all(d.kind != "control" for d in early)
    assert any(d.kind == "deferred" and d.reason == "min_dwell" for d in early)
    assert machine.get_state("a1").state == INTENSIVO

    late = machine.observe(_metric("a1", "s1", 3, 70.0), now=11.0)
    assert any(d.kind == "control" and d.state == NORMAL for d in late)


def test_state_machine_never_exceeds_intensive_quota() -> None:
    machine = AdaptiveStateMachine(
        _settings(trigger_sustain=1, min_dwell=0, max_intensive_agents=1).control,
        clock=lambda: 0.0,
    )

    up = machine.observe(_metric("a1", "s1", 1, 95.0), now=0.0)
    command_id = next(d.command_id for d in up if d.kind == "control")
    machine.on_control_result("a1", command_id or "", "applied", now=0.0)

    denied = machine.observe(_metric("a2", "s2", 1, 95.0), now=0.0)
    assert all(d.kind != "control" for d in denied)
    assert any(d.kind == "deferred" and d.reason == "quota" for d in denied)
    assert machine.intensive_reserved_count() == 1

    repeated = machine.observe(_metric("a2", "s2", 2, 95.0), now=1.0)
    assert all(d.kind != "control" for d in repeated)
    assert machine.intensive_reserved_count() == 1


def test_state_machine_override_forces_dwell_but_not_quota() -> None:
    machine = AdaptiveStateMachine(
        _settings(trigger_sustain=1, min_dwell=0, max_intensive_agents=1).control,
        clock=lambda: 0.0,
    )

    up = machine.observe(_metric("a1", "s1", 1, 95.0), now=0.0)
    command_id = next(d.command_id for d in up if d.kind == "control")
    machine.on_control_result("a1", command_id or "", "applied", now=0.0)
    machine.settings.min_dwell = 10

    quota = machine.override("a2", "s2", INTENSIVO, force=True, now=1.0)
    assert [d.kind for d in quota] == ["deferred"]
    assert quota[0].reason == "quota"

    polite = machine.override("a1", "s1", NORMAL, now=1.0)
    assert [d.kind for d in polite] == ["deferred"]
    assert polite[0].reason == "min_dwell"

    forced = machine.override("a1", "s1", NORMAL, force=True, now=1.0)
    assert len([d for d in forced if d.kind == "control"]) == 1


def test_state_machine_resets_on_new_session() -> None:
    machine = AdaptiveStateMachine(
        _settings(trigger_sustain=1, min_dwell=0, max_intensive_agents=2).control,
        clock=lambda: 0.0,
    )

    up = machine.observe(_metric("a1", "s1", 1, 95.0), now=0.0)
    command_id = next(d.command_id for d in up if d.kind == "control")
    machine.on_control_result("a1", command_id or "", "applied", now=0.0)

    reset = machine.observe(_metric("a1", "s2", 1, 10.0), now=1.0)
    assert any(d.reason == "session_reset" for d in reset)

    state = machine.get_state("a1")
    assert state is not None
    assert state.session_id == "s2"
    assert state.state == NORMAL
    assert state.pending_command_id is None


def test_manager_processes_metrics_persists_events_and_publishes_stats() -> None:
    settings = _settings(trigger_sustain=2, min_dwell=0, max_intensive_agents=1)
    commands: queue.Queue = queue.Queue()
    states: queue.Queue = queue.Queue()
    events: list[dict[str, Any]] = []
    stats = FakeStatsClient()
    manager = AdaptiveManager(
        settings,
        commands_q=commands,
        state_q=states,
        stats_client=stats,
        dispatch_event=events.append,
    )

    manager.process_metric(_metric("a1", "s1", 1, 95.0))
    manager.process_metric(_metric("a1", "s1", 2, 96.0))

    command = commands.get_nowait()
    assert command["agent_id"] == "a1"
    assert command["command_id"]
    assert command["interval"] == 1
    assert command["target_state"] == INTENSIVO
    assert {event["type"] for event in events} == {"threshold", "control"}

    states.put(_ack_event("a1", command["command_id"]))
    manager.drain_state_queue()

    assert manager.machine.get_state("a1").state == INTENSIVO
    assert manager.machine.get_state("a1").pending_command_id is None
    assert any(event["type"] == "ack" for event in events)

    manager.publish_stats()
    assert stats.calls[-1][0] == STATS_HASH_KEY
    assert stats.calls[-1][1]["intensive_agents"] == "1"


def test_manager_handles_override_channel_and_timeout() -> None:
    settings = _settings(min_dwell=0, max_intensive_agents=1)
    commands: queue.Queue = queue.Queue()
    events: list[dict[str, Any]] = []
    manager = AdaptiveManager(
        settings,
        commands_q=commands,
        dispatch_event=events.append,
    )

    payload = json.dumps({"agent_id": "a2", "session_id": "s2", "state": "intensivo"})
    manager.handle_pubsub_message(
        {"channel": CONTROL_OVERRIDE_CHANNEL.encode(), "data": payload.encode()}
    )

    command = commands.get_nowait()
    assert command["agent_id"] == "a2"
    assert command["interval"] == 1

    timeout = {
        "type": "timeout",
        "agent_id": "a2",
        "ts": 1,
        "detail": {"command_id": command["command_id"]},
    }
    manager.process_control_result(timeout)

    assert manager.machine.get_state("a2").pending_command_id is None
    assert any(event["type"] == "timeout" for event in events)
