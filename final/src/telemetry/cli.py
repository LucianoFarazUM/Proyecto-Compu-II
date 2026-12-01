"""CLI unificada del pipeline de telemetría.

La CLI expone un subcomando por proceso del sistema (agente, servidor, gestor,
workers, beat, API y purga). En la Fase 0 los subcomandos existen y muestran
ayuda, pero su lógica se completa en fases posteriores; así ``telemetry --help``
ya documenta la superficie pública del programa.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from . import __version__

# Un subcomando por proceso del diseño (decisión D7).
# El texto es el que aparece resumido en `telemetry --help`.
SUBCOMMANDS: dict[str, str] = {
    "agent": "Recolecta CPU/RAM/disco y envía métricas por TCP al servidor.",
    "server": "Receptor asyncio multi-conexión + gestor adaptativo.",
    "manager": "Gestor adaptativo standalone (útil en desarrollo).",
    "worker": "Worker Celery: cola 'processing' o 'persistence'.",
    "beat": "Planificador periódico de Celery (purga por retención).",
    "api": "API REST (FastAPI) y dashboard web.",
    "purge": "Purga manual de métricas/eventos antiguos.",
}


def _not_implemented(args: argparse.Namespace) -> int:
    """Marcador de posición de la Fase 0.

    Devuelve código 1 para que sea evidente que el subcomando todavía no hace
    nada. En las fases siguientes cada subcomando tendrá su propio handler.
    """
    print(
        f"telemetry: el subcomando '{args.command}' se implementa en fases posteriores.",
        file=sys.stderr,
    )
    return 1


def build_parser() -> argparse.ArgumentParser:
    """Construye el parser con un subcomando por proceso."""
    parser = argparse.ArgumentParser(
        prog="telemetry",
        description="Pipeline de telemetría distribuida con recolección adaptativa.",
    )

    # `--version` imprime "telemetry <versión>" y sale con código 0.
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    # `dest="command"` guarda el nombre del subcomando elegido. Cada subparser
    # define `func`, el callable que `main()` ejecutará (patrón de argparse).
    subparsers = parser.add_subparsers(dest="command", metavar="<comando>")
    for name, help_text in SUBCOMMANDS.items():
        subparser = subparsers.add_parser(name, help=help_text, description=help_text)
        subparser.set_defaults(func=_not_implemented)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Punto de entrada: parsea argumentos y despacha al subcomando elegido.

    ``argv`` permite inyectar argumentos en tests; si es ``None`` argparse usa
    ``sys.argv[1:]``. Retorna el código de salida del proceso.

    Este es el destino de:
    - el console script ``telemetry`` (declarado en pyproject.toml), y
    - ``python -m telemetry`` (vía ``__main__.py``).
    """
    parser = build_parser()
    args = parser.parse_args(argv)

    # Sin subcomando mostramos la ayuda en lugar de terminar con error (exit 2).
    if not hasattr(args, "func"):
        parser.print_help()
        return 0

    return int(args.func(args))


if __name__ == "__main__":  # pragma: no cover
    # Permite ejecutar el módulo directamente: `python src/telemetry/cli.py`.
    raise SystemExit(main())
