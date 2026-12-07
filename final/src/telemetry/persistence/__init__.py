"""Acceso a datos Postgres (Fase 3).

Contiene el esquema, la conexión y el repositorio con escrituras idempotentes
(``INSERT ... ON CONFLICT DO NOTHING``).
"""

from .db import SCHEMA_PATH, connect, init_schema
from .repository import AgentState, Event, Metric, Repository

__all__ = [
    "SCHEMA_PATH",
    "AgentState",
    "Event",
    "Metric",
    "Repository",
    "connect",
    "init_schema",
]
