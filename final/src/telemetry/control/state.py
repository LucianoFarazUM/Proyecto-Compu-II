"""Máquina de decisiones adaptativas (Fase 7, D5).

Este módulo no hace I/O: recibe métricas/resultados y devuelve decisiones que
el gestor transforma en comandos y eventos persistidos.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Callable

from ..config import ControlSettings

NORMAL = "NORMAL"
INTENSIVO = "INTENSIVO"
VALID_STATES = frozenset({NORMAL, INTENSIVO})


@dataclass(slots=True)
class AgentState:
    agent_id: str
    session_id: str
    state: str = NORMAL
    state_since: float = 0.0
    high_streak: int = 0
    low_streak: int = 0
    pending_command_id: str | None = None
    pending_target: str | None = None
    last_deferred_reason: str | None = None


@dataclass(frozen=True, slots=True)
class Decision:
    agent_id: str
    session_id: str
    kind: str
    reason: str
    state: str
    interval: int | None = None
    command_id: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)


def new_command_id() -> str:
    return f"cmd-{uuid.uuid4().hex[:12]}"


def normalize_state(value: Any, *, settings: ControlSettings) -> str | None:
    if value is None:
        return None
    text = str(value).strip().upper()
    if text in VALID_STATES:
        return text
    if text in {"INTENSIVE", "INTENSIVO"}:
        return INTENSIVO
    if text in {"NORMAL", "REGULAR"}:
        return NORMAL
    try:
        interval = int(value)
    except (TypeError, ValueError):
        return None
    if interval == settings.interval_intensive:
        return INTENSIVO
    if interval == settings.interval_normal:
        return NORMAL
    return None


class AdaptiveStateMachine:
    def __init__(
        self,
        settings: ControlSettings,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.clock = clock
        self._agents: dict[str, AgentState] = {}

    def get_state(self, agent_id: str) -> AgentState | None:
        return self._agents.get(agent_id)

    def intensive_reserved_count(self) -> int:
        return sum(
            1
            for state in self._agents.values()
            if state.state == INTENSIVO or state.pending_target == INTENSIVO
        )

    def observe(self, metric: Mapping[str, Any], *, now: float | None = None) -> list[Decision]:
        agent_id = str(metric["agent_id"])
        session_id = str(metric.get("session_id", ""))
        cpu = float(metric["cpu"])
        current = self._now(now)
        state, reset = self._ensure_agent(agent_id, session_id, current)
        decisions: list[Decision] = []

        if reset:
            decisions.append(
                Decision(
                    agent_id=agent_id,
                    session_id=session_id,
                    kind="threshold",
                    reason="session_reset",
                    state=state.state,
                    detail={"kind": "session_reset"},
                )
            )

        high = cpu >= self.settings.trigger_threshold
        low = cpu < self.settings.recover_threshold

        if high:
            state.high_streak += 1
            state.low_streak = 0
            if state.high_streak == 1:
                decisions.append(
                    self._threshold_decision(
                        state, "cpu_high", cpu, self.settings.trigger_threshold
                    )
                )
        elif low:
            state.low_streak += 1
            state.high_streak = 0
            if state.low_streak == 1:
                decisions.append(
                    self._threshold_decision(
                        state, "cpu_recover", cpu, self.settings.recover_threshold
                    )
                )
        else:
            state.high_streak = 0
            state.low_streak = 0

        if state.state == NORMAL and state.high_streak >= self.settings.trigger_sustain:
            decisions.extend(
                self._request_state(
                    state,
                    INTENSIVO,
                    reason="trigger_sustained",
                    now=current,
                    detail={"cpu": cpu, "streak": state.high_streak},
                )
            )
        elif state.state == INTENSIVO and state.low_streak >= self.settings.recover_sustain:
            decisions.extend(
                self._request_state(
                    state,
                    NORMAL,
                    reason="recover_sustained",
                    now=current,
                    detail={"cpu": cpu, "streak": state.low_streak},
                )
            )

        return decisions

    def override(
        self,
        agent_id: str,
        session_id: str,
        target: Any,
        *,
        force: bool = False,
        command_id: str | None = None,
        now: float | None = None,
    ) -> list[Decision]:
        resolved = normalize_state(target, settings=self.settings)
        if resolved is None:
            return []
        current = self._now(now)
        state, _ = self._ensure_agent(agent_id, session_id, current)

        if state.pending_target == resolved:
            return []
        if state.state == resolved and state.pending_command_id is None:
            return []

        return self._request_state(
            state,
            resolved,
            reason="manual_override",
            now=current,
            detail={"force": bool(force)},
            force=force,
            command_id=command_id,
        )

    def on_control_result(
        self,
        agent_id: str,
        command_id: str,
        status: str,
        *,
        now: float | None = None,
    ) -> list[Decision]:
        state = self._agents.get(agent_id)
        if state is None or state.pending_command_id != command_id:
            return []

        pending_target = state.pending_target
        state.pending_command_id = None
        state.pending_target = None
        state.high_streak = 0
        state.low_streak = 0
        state.last_deferred_reason = None

        if status == "applied" and pending_target in VALID_STATES:
            state.state = pending_target
            state.state_since = self._now(now)
        return []

    def reset_session(self, agent_id: str, session_id: str, *, now: float | None = None) -> None:
        current = self._now(now)
        self._agents[agent_id] = AgentState(
            agent_id=agent_id,
            session_id=session_id,
            state=NORMAL,
            state_since=current,
        )

    def _now(self, now: float | None) -> float:
        return self.clock() if now is None else float(now)

    def _ensure_agent(self, agent_id: str, session_id: str, now: float) -> tuple[AgentState, bool]:
        state = self._agents.get(agent_id)
        if state is None:
            state = AgentState(agent_id=agent_id, session_id=session_id, state_since=now)
            self._agents[agent_id] = state
            return state, False
        if session_id and state.session_id and session_id != state.session_id:
            self.reset_session(agent_id, session_id, now=now)
            return self._agents[agent_id], True
        return state, False

    def _threshold_decision(
        self,
        state: AgentState,
        kind: str,
        value: float,
        threshold: float,
    ) -> Decision:
        return Decision(
            agent_id=state.agent_id,
            session_id=state.session_id,
            kind="threshold",
            reason="threshold_crossed",
            state=state.state,
            detail={"kind": kind, "value": value, "threshold": threshold, "streak": 1},
        )

    def _request_state(
        self,
        state: AgentState,
        target: str,
        *,
        reason: str,
        now: float,
        detail: Mapping[str, Any],
        force: bool = False,
        command_id: str | None = None,
    ) -> list[Decision]:
        if not force and (now - state.state_since) < self.settings.min_dwell:
            return [self._deferred(state, target, "min_dwell", detail)]

        if (
            target == INTENSIVO
            and self.intensive_reserved_count() >= self.settings.max_intensive_agents
        ):
            return [self._deferred(state, target, "quota", detail)]

        resolved_command_id = command_id or new_command_id()
        state.pending_command_id = resolved_command_id
        state.pending_target = target
        state.last_deferred_reason = None

        interval = (
            self.settings.interval_intensive
            if target == INTENSIVO
            else self.settings.interval_normal
        )
        extra = {
            "target_state": target,
            "interval": interval,
            "command_id": resolved_command_id,
            **dict(detail),
        }
        return [
            Decision(
                agent_id=state.agent_id,
                session_id=state.session_id,
                kind="control",
                reason=reason,
                state=target,
                interval=interval,
                command_id=resolved_command_id,
                detail=extra,
            )
        ]

    def _deferred(
        self,
        state: AgentState,
        target: str,
        reason: str,
        detail: Mapping[str, Any],
    ) -> Decision:
        if state.last_deferred_reason == reason:
            return Decision(
                agent_id=state.agent_id,
                session_id=state.session_id,
                kind="none",
                reason=reason,
                state=state.state,
                detail={},
            )
        state.last_deferred_reason = reason
        return Decision(
            agent_id=state.agent_id,
            session_id=state.session_id,
            kind="deferred",
            reason=reason,
            state=state.state,
            detail={"target_state": target, **dict(detail)},
        )


__all__ = [
    "INTENSIVO",
    "NORMAL",
    "VALID_STATES",
    "AdaptiveStateMachine",
    "AgentState",
    "Decision",
    "new_command_id",
    "normalize_state",
]
