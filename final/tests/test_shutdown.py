"""Pruebas del apagado ordenado (Fase 1)."""

from __future__ import annotations

import signal

from telemetry.shutdown import ShutdownController, install_signal_handlers


def test_controller_request_and_wait() -> None:
    c = ShutdownController()
    assert c.is_requested is False
    assert c.wait(timeout=0.01) is False
    c.request()
    assert c.is_requested is True
    assert c.wait(timeout=0.01) is True


def test_install_and_uninstall_restores_handler() -> None:
    original = signal.getsignal(signal.SIGTERM)
    c = ShutdownController()
    try:
        c.install(signals=(signal.SIGTERM,))
        assert signal.getsignal(signal.SIGTERM) != original
    finally:
        c.uninstall()
    assert signal.getsignal(signal.SIGTERM) == original


def test_install_signal_handlers_callback() -> None:
    calls: list[str] = []
    uninstall = install_signal_handlers(lambda: calls.append("stop"), signals=(signal.SIGTERM,))
    try:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        handler(signal.SIGTERM, None)  # type: ignore[misc]
        assert calls == ["stop"]
    finally:
        uninstall()
