"""Configuración de logging (Fase 1).

Objetivo: un setup simple y consistente para todos los subcomandos.

Reglas:
- El nivel se toma de Settings.log_level (que ya pasó por la precedencia D7).
- NUNCA logueamos el token. El helper `settings_as_log_dict` de config.py lo
  enmascara; este módulo no toca el token.
- Usamos logging estándar de la stdlib (sin dependencias extra).
"""

from __future__ import annotations

import logging
import sys

# Formato compacto pero útil: tiempo, nivel, logger, mensaje.
# El nombre del logger (telemetry.server, telemetry.agent...) permite filtrar.
_LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
_LOG_DATEFMT = "%Y-%m-%dT%H:%M:%S%z"


def setup_logging(level: str = "INFO") -> None:
    """Configura el logging raíz del proceso.

    Es idempotente en la práctica: ``force=True`` (Python 3.8+) reemplaza
    handlers previos, evitando logs duplicados si se llama dos veces (p.ej. en
    tests).

    Args:
        level: nombre de nivel (DEBUG, INFO, WARNING, ERROR...). Si viene un
            valor inválido, caemos a INFO y avisamos.
    """
    level_name = (level or "INFO").upper()
    numeric_level = getattr(logging, level_name, None)
    if not isinstance(numeric_level, int):
        numeric_level = logging.INFO
        invalid = True
    else:
        invalid = False

    logging.basicConfig(
        level=numeric_level,
        format=_LOG_FORMAT,
        datefmt=_LOG_DATEFMT,
        stream=sys.stderr,  # logs a stderr; stdout queda libre para output real
        force=True,
    )

    if invalid:
        logging.getLogger(__name__).warning(
            "Nivel de log inválido %r; usando INFO", level
        )
