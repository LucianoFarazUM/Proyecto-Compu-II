"""Pipeline de telemetría distribuida con recolección adaptativa.

Este paquete agrupa todos los procesos del sistema:
- ``telemetry.agent``: agente que recolecta y envía métricas.
- ``telemetry.server``: receptor asyncio y plano de control.
- ``telemetry.control``: gestor adaptativo (histéresis).
- ``telemetry.workers``: tareas Celery de procesamiento/persistencia.
- ``telemetry.persistence``: acceso a Postgres.
- ``telemetry.api``: API REST y dashboard.
"""

# Versión expuesta por ``telemetry --version`` y por el paquete.
__version__ = "0.1.0"

__all__ = ["__version__"]
