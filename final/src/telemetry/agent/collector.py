"""Recolección de métricas del host (Fase 5).

CPU se mide de forma no bloqueante (``interval=None``) y el agente controla el
ritmo de muestreo con su propio sleep.
"""

from __future__ import annotations

from dataclasses import dataclass

import psutil


@dataclass(frozen=True, slots=True)
class HostMetrics:
    cpu: float
    ram: float
    disk: float


def collect_metrics(*, disk_path: str = "/") -> HostMetrics:
    """Lee CPU/RAM/disco usando psutil."""
    cpu = float(psutil.cpu_percent(interval=None))
    ram = float(psutil.virtual_memory().percent)
    disk = float(psutil.disk_usage(disk_path).percent)
    return HostMetrics(cpu=cpu, ram=ram, disk=disk)
