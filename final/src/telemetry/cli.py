"""CLI unificada del pipeline de telemetría (Fase 1).

Define los subcomandos con sus flags, resuelve configuración (CLI > env > TOML
> defaults) vía :mod:`telemetry.config`, configura logging y delega en un
``run()`` por subcomando. En fases posteriores cada ``run_*`` reemplazará el
stub por la implementación real.

Patrón de argparse usado:
- Se guarda ``func`` y ``func_kwargs`` en cada subparser para que ``main()``
  solo construya ``Settings`` una vez y ejecute el handler.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Sequence

from . import __version__
from .config import ConfigError, load_settings, settings_as_log_dict
from .logging import setup_logging

log = logging.getLogger(__name__)

# Tipo de los handlers: reciben (args, settings) y devuelven código de salida.
RunFn = Callable[[argparse.Namespace, object], int]


# ---------------------------------------------------------------------------
# Stubs por subcomando (se reemplazan en fases siguientes)
# ---------------------------------------------------------------------------


def _run_agent(args: argparse.Namespace, settings: object) -> int:
    """Ejecuta el agente (Fase 5)."""
    import socket

    from .agent.client import AgentClient

    server = settings.server  # type: ignore[attr-defined]
    if not server:
        print("telemetry agent: falta --server HOST:PORT", file=sys.stderr)
        return 2
    agent_id = settings.agent_id or socket.gethostname()  # type: ignore[attr-defined]
    client = AgentClient.from_server_address(
        server,
        agent_id=agent_id,
        auth_token=settings.auth_token,  # type: ignore[attr-defined]
        interval=settings.interval,  # type: ignore[attr-defined]
    )
    log.info(
        "agent: server=%s agent_id=%s interval=%ss session_id=%s",
        server,
        agent_id,
        settings.interval,
        client.state.session_id,
    )  # type: ignore[attr-defined]
    client.run()
    return 0


def _run_server(args: argparse.Namespace, settings: object) -> int:
    """Ejecuta el receptor asyncio (Fase 6)."""
    import asyncio

    from .server.main import run_server

    log.info("server: bind=%s", settings.bind)  # type: ignore[attr-defined]
    try:
        asyncio.run(run_server(settings))  # type: ignore[arg-type]
    except KeyboardInterrupt:
        return 0
    return 0


def _run_manager(args: argparse.Namespace, settings: object) -> int:
    """Ejecuta el gestor adaptativo standalone (Fase 7)."""
    from .control.manager import AdaptiveManager

    log.info("manager: redis=%s", settings.redis_url)  # type: ignore[attr-defined]
    manager = AdaptiveManager(settings)  # type: ignore[arg-type]
    try:
        manager.run()
    except KeyboardInterrupt:
        return 0
    return 0


def _run_worker(args: argparse.Namespace, settings: object) -> int:
    """Ejecuta el worker Celery (Fase 4)."""
    from .celery_app import TASKS_QUEUE, create_celery_app

    queue = settings.queue or TASKS_QUEUE  # type: ignore[attr-defined]
    concurrency = int(settings.concurrency)  # type: ignore[attr-defined]
    log.info("worker: queue=%s concurrency=%s", queue, concurrency)
    celery_app = create_celery_app(settings)  # type: ignore[arg-type]
    argv = [
        "worker",
        "--loglevel",
        str(settings.log_level).lower(),  # type: ignore[attr-defined]
        "-Q",
        queue,
        "-c",
        str(concurrency),
    ]
    celery_app.worker_main(argv)
    return 0


def _run_api(args: argparse.Namespace, settings: object) -> int:
    """Ejecuta la API FastAPI con uvicorn (Fase 8)."""
    import uvicorn

    from .api.main import create_api_app

    host = settings.api_host  # type: ignore[attr-defined]
    port = settings.api_port  # type: ignore[attr-defined]
    log.info("api: host=%s port=%s", host, port)
    app = create_api_app(settings)  # type: ignore[arg-type]
    uvicorn.run(app, host=host, port=port, log_level=str(settings.log_level).lower())  # type: ignore[attr-defined]
    return 0


def _run_purge(args: argparse.Namespace, settings: object) -> int:
    """Ejecuta la purga manual (Fase 4)."""
    from .workers.tasks import run_purge

    log.info("purge: db=%s purge_days=%s", settings.db_url, settings.retention.purge_days)  # type: ignore[attr-defined]
    result = run_purge(settings)  # type: ignore[arg-type]
    print(f"purge: deleted={result['deleted']} days={result['days']}")
    return 0


# ---------------------------------------------------------------------------
# Helpers para definir flags comunes
# ---------------------------------------------------------------------------


def _add_common_flags(parser: argparse.ArgumentParser) -> None:
    """Flags compartidos por todos los subcomandos.

    Importante: usamos ``default=None`` para que, si el usuario NO pasa el flag,
    ``load_settings`` sepa que debe respetar env/TOML/default. Si tuviéramos
    ``default=...`` aquí, argparse lo escribiría siempre y pisaría capas
    inferiores.
    """
    parser.add_argument(
        "--config",
        metavar="PATH",
        default=None,
        help="Ruta al archivo TOML de configuración (por defecto busca ./config.toml).",
    )
    parser.add_argument(
        "--redis-url",
        dest="redis_url",
        metavar="URL",
        default=None,
        help="URL de Redis (env: TELEMETRY_REDIS_URL).",
    )
    parser.add_argument(
        "--db-url",
        dest="db_url",
        metavar="URL",
        default=None,
        help="URL de Postgres (env: TELEMETRY_DB_URL).",
    )
    parser.add_argument(
        "--auth-token",
        dest="auth_token",
        metavar="TOKEN",
        default=None,
        help="Token compartido agente/servidor (env: TELEMETRY_AUTH_TOKEN).",
    )
    parser.add_argument(
        "--log-level",
        dest="log_level",
        metavar="LEVEL",
        default=None,
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Nivel de logging (env: TELEMETRY_LOG_LEVEL).",
    )


# ---------------------------------------------------------------------------
# Construcción del parser
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    """Construye el parser con subcomandos y flags de cada proceso."""
    parser = argparse.ArgumentParser(
        prog="telemetry",
        description="Pipeline de telemetría distribuida con recolección adaptativa.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    subparsers = parser.add_subparsers(dest="command", metavar="<comando>")
    subparsers.required = False  # Si no hay comando, mostramos ayuda (ver main()).

    # ---- agent ----
    agent = subparsers.add_parser(
        "agent",
        help="Recolecta CPU/RAM/disco y envía métricas por TCP al servidor.",
        description="Agente de telemetría (implementación en Fase 5).",
    )
    _add_common_flags(agent)
    agent.add_argument(
        "--server",
        metavar="HOST:PORT",
        default=None,
        help="Dirección del servidor receptor (env: TELEMETRY_SERVER).",
    )
    agent.add_argument(
        "--agent-id",
        dest="agent_id",
        metavar="ID",
        default=None,
        help="Identificador estable del agente (env: TELEMETRY_AGENT_ID).",
    )
    agent.add_argument(
        "--interval",
        type=int,
        metavar="SEC",
        default=None,
        help="Intervalo inicial de muestreo en segundos (env: TELEMETRY_INTERVAL).",
    )
    agent.set_defaults(func=_run_agent)

    # ---- server ----
    server = subparsers.add_parser(
        "server",
        help="Receptor asyncio multi-conexión + gestor adaptativo.",
        description="Receptor TCP del servidor (implementación en Fase 6).",
    )
    _add_common_flags(server)
    server.add_argument(
        "--bind",
        metavar="HOST:PORT",
        default=None,
        help="Dirección de escucha (env: TELEMETRY_BIND).",
    )
    server.set_defaults(func=_run_server)

    # ---- manager ----
    manager = subparsers.add_parser(
        "manager",
        help="Gestor adaptativo standalone (útil en desarrollo).",
        description="Proceso Gestor Adaptativo sin el receptor (Fase 7).",
    )
    _add_common_flags(manager)
    manager.set_defaults(func=_run_manager)

    # ---- worker ----
    worker = subparsers.add_parser(
        "worker",
        help="Worker Celery: cola única 'tasks' (escalable).",
        description="Ejecuta tareas Celery (implementación en Fase 4).",
    )
    _add_common_flags(worker)
    worker.add_argument(
        "--queue",
        dest="queue",
        metavar="NAME",
        choices=["tasks"],
        default=None,
        help="Cola a consumir: 'tasks' (env: TELEMETRY_QUEUE).",
    )
    worker.add_argument(
        "--concurrency",
        type=int,
        metavar="N",
        default=None,
        help="Número de procesos/hilos del worker (env: TELEMETRY_CONCURRENCY).",
    )
    worker.set_defaults(func=_run_worker)

    # ---- api ----
    api = subparsers.add_parser(
        "api",
        help="API REST (FastAPI) y dashboard web.",
        description="Servidor HTTP de la API (implementación en Fase 8).",
    )
    _add_common_flags(api)
    api.add_argument(
        "--host",
        metavar="HOST",
        default=None,
        help="Host de escucha de la API (env: TELEMETRY_API_HOST).",
    )
    api.add_argument(
        "--port",
        type=int,
        metavar="PORT",
        default=None,
        help="Puerto de escucha de la API (env: TELEMETRY_API_PORT).",
    )
    api.set_defaults(func=_run_api)

    # ---- purge ----
    purge = subparsers.add_parser(
        "purge",
        help="Purga manual de métricas/eventos antiguos.",
        description="Ejecuta purga una vez y sale (Fase 3).",
    )
    _add_common_flags(purge)
    purge.add_argument(
        "--purge-days",
        "--days",
        dest="purge_days",
        type=int,
        metavar="DAYS",
        default=None,
        help="Días de retención (env: TELEMETRY_PURGE_DAYS).",
    )
    purge.set_defaults(func=_run_purge)

    return parser


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> int:
    """Punto de entrada: parsea, resuelve Settings, configura logging y ejecuta."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if not hasattr(args, "func"):
        parser.print_help()
        return 0

    try:
        settings = load_settings(args)
    except ConfigError as exc:
        # Error de config antes de logging: usamos stderr directo.
        print(f"telemetry: error de configuración: {exc}", file=sys.stderr)
        return 2

    setup_logging(settings.log_level)
    log.debug("Configuración resuelta: %s", settings_as_log_dict(settings))

    return int(args.func(args, settings))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
