"""Utilidades de apagado ordenado (Fase 1).

Los procesos largos (server, agent, workers, api) deben responder a SIGTERM y
SIGINT liberando recursos: cerrar sockets, hacer flush, salir del loop.

Este módulo ofrece un patrón pequeño basado en ``threading.Event`` que sirve
tanto para código síncrono como para integrarse con asyncio en fases futuras.

No lo usamos todavía en los stubs de Fase 1, pero dejamos el contrato listo
para que Fase 5/6/7/8 lo reutilicen sin reinventarlo.
"""

from __future__ import annotations

import logging
import signal
import threading
from collections.abc import Callable
from types import FrameType

log = logging.getLogger(__name__)


class ShutdownController:
    """Registra handlers de señal y expone un evento de parada.

    Uso típico (síncrono):
        shutdown = ShutdownController()
        shutdown.install()
        while not shutdown.wait(timeout=1.0):
            hacer_trabajo()
        cleanup()

    Uso con asyncio (fases futuras): se puede consultar ``is_set`` o pasar el
    evento a un bridge; la instalación de señales debe hacerse en el hilo main.
    """

    def __init__(self) -> None:
        self._event = threading.Event()
        self._previous: dict[int, signal.Handlers] = {}

    @property
    def is_requested(self) -> bool:
        """True si llegó SIGTERM/SIGINT (o se pidió stop manual)."""
        return self._event.is_set()

    def request(self) -> None:
        """Pide parada manual (útil en tests o desde otro hilo)."""
        self._event.set()

    def wait(self, timeout: float | None = None) -> bool:
        """Espera hasta que se pida parada o venza el timeout.

        Devuelve True si se pidió parada, False si venció el timeout.
        """
        return self._event.wait(timeout=timeout)

    def install(self, signals: tuple[int, ...] = (signal.SIGTERM, signal.SIGINT)) -> None:
        """Instala handlers que activan el evento.

        Guarda los handlers anteriores para poder restaurarlos con
        ``uninstall()``. Es seguro llamarlo solo desde el hilo principal.
        """
        for sig in signals:
            previous = signal.getsignal(sig)
            self._previous[sig] = previous  # type: ignore[assignment]
            signal.signal(sig, self._handle)

    def uninstall(self) -> None:
        """Restaura los handlers anteriores (útil en tests)."""
        for sig, previous in self._previous.items():
            signal.signal(sig, previous)
        self._previous.clear()

    def _handle(self, signum: int, _frame: FrameType | None) -> None:
        # Handler de señal: debe hacer lo mínimo posible. Solo marcamos el
        # evento; el trabajo real de cleanup ocurre en el loop principal.
        try:
            name = signal.Signals(signum).name
        except ValueError:
            name = str(signum)
        log.info("Señal %s recibida; solicitando apagado ordenado", name)
        self._event.set()


def install_signal_handlers(
    on_shutdown: Callable[[], None],
    signals: tuple[int, ...] = (signal.SIGTERM, signal.SIGINT),
) -> Callable[[], None]:
    """Forma funcional simple: ejecuta un callback al recibir señal.

    Devuelve una función ``uninstall()`` que restaura los handlers previos.
    Útil cuando no se necesita el patrón de polling con Event.
    """
    previous: dict[int, signal.Handlers] = {}

    def _handler(signum: int, _frame: FrameType | None) -> None:
        try:
            name = signal.Signals(signum).name
        except ValueError:
            name = str(signum)
        log.info("Señal %s recibida; ejecutando callback de apagado", name)
        on_shutdown()

    for sig in signals:
        previous[sig] = signal.getsignal(sig)  # type: ignore[assignment]
        signal.signal(sig, _handler)

    def uninstall() -> None:
        for sig, prev in previous.items():
            signal.signal(sig, prev)

    return uninstall
