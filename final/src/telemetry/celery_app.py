"""Configuración de Celery (Fase 4, D1 y D2).

Un solo worker escalable consume la cola ``tasks``. No hay rutas por tipo de
tarea, no hay cola ``persistence`` y no se usa Celery Beat.
"""

from __future__ import annotations

from celery import Celery

from .config import Settings, load_settings

TASKS_QUEUE = "tasks"


def create_celery_app(settings: Settings | None = None) -> Celery:
    """Crea la app Celery usando la configuración resuelta."""
    resolved = settings or load_settings(None)
    app = Celery("telemetry", broker=resolved.redis_url, backend=resolved.redis_url)
    app.conf.update(
        task_default_queue=TASKS_QUEUE,
        task_default_exchange=TASKS_QUEUE,
        task_default_routing_key=TASKS_QUEUE,
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        timezone="UTC",
        enable_utc=True,
        # Acks tardíos por defecto; las tareas no idempotentes deben desactivarlo
        # explícitamente (D2: "acks_late acorde a idempotencia").
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        task_ignore_result=True,
    )
    return app


app = create_celery_app()
