from __future__ import annotations

import logging
import queue
import threading
from dataclasses import dataclass
from typing import Any, Callable

from ..workers.tasks import persist_event, process_metric, update_agent_state
from .stats import ServerStats

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class PublishItem:
    kind: str
    payload: dict[str, Any]


class Publisher(threading.Thread):
    """Consume colas y ejecuta .delay() fuera del event loop."""

    daemon = True

    def __init__(
        self,
        stats: ServerStats,
        *,
        metrics_maxsize: int = 1000,
        dispatch_metric: Callable[[dict[str, Any]], Any] | None = None,
        dispatch_event: Callable[[dict[str, Any]], Any] | None = None,
        dispatch_agent_state: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        super().__init__(name="telemetry-publisher")
        self.stats = stats
        self.events_q: queue.Queue[PublishItem | None] = queue.Queue()
        self.metrics_q: queue.Queue[PublishItem | None] = queue.Queue(maxsize=metrics_maxsize)
        self._stop = threading.Event()
        self._dispatch_metric = dispatch_metric or (lambda p: process_metric.delay(p))
        self._dispatch_event = dispatch_event or (lambda p: persist_event.delay(p))
        self._dispatch_agent_state = dispatch_agent_state or (lambda p: update_agent_state.delay(p))

    def stop(self) -> None:
        self._stop.set()
        # desbloquea el get() si estaba esperando métricas
        try:
            self.events_q.put_nowait(None)
        except queue.Full:
            pass

    def enqueue_metric(self, payload: dict[str, Any]) -> bool:
        item = PublishItem("metric", payload)
        try:
            self.metrics_q.put_nowait(item)
            self.stats.inc_metrics_enqueued()
            self._refresh_depth()
            return True
        except queue.Full:
            self.stats.inc_dropped()
            self._refresh_depth()
            return False

    def enqueue_event(self, payload: dict[str, Any]) -> None:
        self.events_q.put(PublishItem("event", payload))
        self.stats.inc_events_enqueued()
        self._refresh_depth()

    def enqueue_agent_state(self, payload: dict[str, Any]) -> None:
        self.events_q.put(PublishItem("agent_state", payload))
        self.stats.inc_events_enqueued()
        self._refresh_depth()

    def _refresh_depth(self) -> None:
        self.stats.set_queue_depth(self.metrics_q.qsize() + self.events_q.qsize())

    def run(self) -> None:
        while not self._stop.is_set():
            item = self._get_next()
            if item is None:
                if self._stop.is_set():
                    # drenar eventos pendientes antes de salir
                    self._drain_remaining()
                    break
                continue
            self._safe_dispatch(item)
            self._refresh_depth()
        self._refresh_depth()

    def _drain_remaining(self) -> None:
        while True:
            try:
                item = self.events_q.get_nowait()
            except queue.Empty:
                break
            if item is None:
                continue
            self._safe_dispatch(item)

    def _get_next(self) -> PublishItem | None:
        try:
            item = self.events_q.get_nowait()
            return item
        except queue.Empty:
            pass
        try:
            return self.metrics_q.get(timeout=0.2)
        except queue.Empty:
            return None

    def _safe_dispatch(self, item: PublishItem) -> None:
        try:
            self._dispatch(item)
        except Exception as exc:  # noqa: BLE001 - no debe tumbar el hilo
            log.warning("publisher no pudo despachar %s: %s", item.kind, exc)

    def _dispatch(self, item: PublishItem) -> None:
        if item.kind == "metric":
            self._dispatch_metric(item.payload)
        elif item.kind == "event":
            self._dispatch_event(item.payload)
        elif item.kind == "agent_state":
            self._dispatch_agent_state(item.payload)
        else:
            log.warning("publisher item desconocido: %s", item.kind)
