"""Permite ejecutar el paquete con ``python -m telemetry``.

Equivale al console script ``telemetry``: delega todo en ``cli.main`` y usa su
valor de retorno como código de salida del proceso.
"""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
