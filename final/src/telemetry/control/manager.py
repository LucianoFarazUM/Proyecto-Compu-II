"""Proceso gestor adaptativo (Fase 7, D3/D5).

Corre fuera del event loop del receptor: se suscribe a Redis, decide con la
máquina de estados, entrega comandos por ``mp.Queue`` y persiste el historial
de control usando la tarea de Celery.
"""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
from collections.abc import Mapping
from typing import Any, Callable

import redis

from ..config import Settings, load_settings
from ..workers.tasks import PROCESSED_METRICS_CHANNEL, persist_event
from .state import (
    INTENSIVO,
    NORMAL,
    AdaptiveStateMachine,
    normalize_state,
)

log = logging.getLogger(__name__)

CONTROL_OVERRIDE_CHANNEL = "control_override"
STATS_HASH_KEY = "telemetry:stats"


class AdaptiveManager:
    def __init__(
        self,
        settings: Settings | None = None,
        *,
        commands_q: Any | None = None,
        state_q: Any | None = None,
        pubsub: Any | None = None,
        stats_client: Any | None = None,
        dispatch_event: Callable[[dict[str, Any]], Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings or load_settings(None)
        self.machine = AdaptiveStateMachine(self.settings.control, clock=clock)
        self.commands_q = commands_q
        self.state_q = state_q
        self._pubsub = pubsub
        self._stats_client = stats_client
        self._dispatch_event = dispatch_event or (lambda event: persist_event.delay(event))
        self._stop = threading.Event()

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        owns_client = self._stats_client is None
        client = self._stats_client or redis.Redis.from_url(self.settings.redis_url)
        pubsub = self._pubsub or client.pubsub()
        last_stats = 0.0
        try:
            pubsub.subscribe(PROCESSED_METRICS_CHANNEL, CONTROL_OVERRIDE_CHANNEL)
            while not self._stop.is_set():
                self.drain_state_queue()
                try:
                    message = pubsub.get_message(timeout=0.2, ignore_subscribe_messages=True)
                except Exception as exc:  # noqa: BLE001
                    log.warning("manager: error leyendo Redis: %s", exc)
                    message = None
                if message:
                    self.handle_pubsub_message(message)
                now = time.monotonic()
                if now - last_stats >= 2.0:
                    self.publish_stats()
                    last_stats = now
        finally:
            try:
                pubsub.close()
            except Exception:
                pass
            if owns_client:
                try:
                    client.close()
                except Exception:
                    pass

    def handle_pubsub_message(self, message: Mapping[str, Any]) -> None:
        channel = message.get("channel")
        if isinstance(channel, bytes):
            channel = channel.decode("utf-8")
        data = message.get("data")
        if isinstance(data, (bytes, bytearray)):
            data = data.decode("utf-8")
        if isinstance(data, str):
            try:
                payload = json.loads(data)
            except json.JSONDecodeError:
                log.warning("manager: payload inválido en %s", channel)
                return
        elif isinstance(data, Mapping):
            payload = dict(data)
        else:
            return

        if channel == PROCESSED_METRICS_CHANNEL:
            self.process_metric(payload)
        elif channel == CONTROL_OVERRIDE_CHANNEL:
            self.process_override(payload)

    def process_metric(self, payload: Mapping[str, Any]) -> None:
        self._apply_decisions(self.machine.observe(payload))

    def process_override(self, payload: Mapping[str, Any]) -> None:
        agent_id = payload.get("agent_id")
        if not agent_id:
            return
        session_id = str(payload.get("session_id", ""))
        target = payload.get("state", payload.get("target_state"))
        if target is None and payload.get("interval") is not None:
            target = payload.get("interval")
        self._apply_decisions(
            self.machine.override(
                str(agent_id),
                session_id,
                target,
                force=bool(payload.get("force", False)),
                command_id=payload.get("command_id"),
            )
        )

    def drain_state_queue(self) -> None:
        if self.state_q is None:
            return
        while not self._stop.is_set():
            try:
                event = self.state_q.get_nowait()
            except queue.Empty:
                return
            except (OSError, ValueError):
                return
            if event is None:
                self.stop()
                return
            self.process_control_result(event)

    def process_control_result(self, event: Mapping[str, Any]) -> None:
        event_type = event.get("type")
        if event_type in {"ack", "timeout"}:
            detail = event.get("detail") or {}
            status = "timeout" if event_type == "timeout" else str(detail.get("status", "applied"))
            self.machine.on_control_result(
                str(event.get("agent_id", "")),
                str(detail.get("command_id", "")),
                status,
            )
        self._persist_event(dict(event))

    def publish_stats(self) -> None:
        client = self._stats_client or redis.Redis.from_url(self.settings.redis_url)
        try:
            client.hset(
                STATS_HASH_KEY,
                mapping={
                    "intensive_agents": str(self.machine.intensive_reserved_count()),
                    "manager_updated_ts": str(int(time.time())),
                },
            )
        finally:
            if self._stats_client is None:
                client.close()

    def _apply_decisions(self, decisions: list[Any]) -> None:
        for decision in decisions:
            if decision.kind == "none":
                continue
            self._persist_event(self._event_from_decision(decision))
            if decision.kind == "control":
                self._send_command(decision)

    def _event_from_decision(self, decision: Any) -> dict[str, Any]:
        return {
            "type": decision.kind,
            "agent_id": decision.agent_id,
            "ts": int(time.time() * 1000),
            "detail": {
                **decision.detail,
                "reason": decision.reason,
                "state": decision.state,
            },
        }

    def _send_command(self, decision: Any) -> None:
        if self.commands_q is None:
            return
        command = {
            "agent_id": decision.agent_id,
            "session_id": decision.session_id,
            "command_id": decision.command_id,
            "action": "set_interval",
            "interval": decision.interval,
            "target_state": decision.state,
            "reason": decision.reason,
        }
        try:
            self.commands_q.put_nowait(command)
        except Exception as exc:  # noqa: BLE001
            log.warning("manager: no pudo entregar comando a %s: %s", decision.agent_id, exc)

    def _persist_event(self, event: dict[str, Any]) -> None:
        try:
            self._dispatch_event(event)
        except Exception as exc:  # noqa: BLE001
            log.warning("manager: no pudo persistir evento %s: %s", event.get("type"), exc)


def run_manager_process(
    settings: Settings | None = None,
    commands_q: Any | None = None,
    state_q: Any | None = None,
) -> None:
    AdaptiveManager(settings, commands_q=commands_q, state_q=state_q).run()


__all__ = [
    "CONTROL_OVERRIDE_CHANNEL",
    "STATS_HASH_KEY",
    "AdaptiveManager",
    "run_manager_process",
]
