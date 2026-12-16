"""Contadores del receptor (Fase 6, D6).

Los contadores viven en RAM del proceso server y se publican a Redis en un hash
para que la API los lea entre contenedores.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field

import redis

log = logging.getLogger(__name__)

STATS_HASH_KEY = "telemetry:stats"


@dataclass
class ServerStats:
    queue_depth: int = 0
    dropped_metrics_total: int = 0
    rate_limited_total: int = 0
    events_enqueued_total: int = 0
    metrics_enqueued_total: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def set_queue_depth(self, value: int) -> None:
        with self._lock:
            self.queue_depth = value

    def inc_dropped(self, n: int = 1) -> None:
        with self._lock:
            self.dropped_metrics_total += n

    def inc_rate_limited(self, n: int = 1) -> None:
        with self._lock:
            self.rate_limited_total += n

    def inc_events_enqueued(self, n: int = 1) -> None:
        with self._lock:
            self.events_enqueued_total += n

    def inc_metrics_enqueued(self, n: int = 1) -> None:
        with self._lock:
            self.metrics_enqueued_total += n

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "queue_depth": self.queue_depth,
                "dropped_metrics_total": self.dropped_metrics_total,
                "rate_limited_total": self.rate_limited_total,
                "events_enqueued_total": self.events_enqueued_total,
                "metrics_enqueued_total": self.metrics_enqueued_total,
            }


class StatsReporter(threading.Thread):
    """Publica stats periódicamente en Redis; nunca tumba el server."""

    daemon = True

    def __init__(self, redis_url: str, stats: ServerStats, *, interval: float = 2.0) -> None:
        super().__init__(name="telemetry-stats")
        self.redis_url = redis_url
        self.stats = stats
        self.interval = interval
        self._stop = threading.Event()

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                self.publish_once()
            except Exception as exc:  # noqa: BLE001 - no debe tumbar el proceso
                log.warning("no se pudo publicar stats en Redis: %s", exc)
            self._stop.wait(self.interval)

    def publish_once(self) -> None:
        client = redis.Redis.from_url(self.redis_url)
        try:
            payload = {k: str(v) for k, v in self.stats.snapshot().items()}
            payload["updated_ts"] = str(int(time.time()))
            client.hset(STATS_HASH_KEY, mapping=payload)
        finally:
            client.close()
