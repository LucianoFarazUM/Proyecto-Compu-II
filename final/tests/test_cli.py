"""Pruebas de la CLI (Fases 0 y 1).

Cubren dos cosas:
- Fase 0: el paquete se instala, la ayuda lista subcomandos y el entrypoint
  funciona.
- Fase 1: los subcomandos exponen flags, el parseo es correcto y los stubs
  devuelven código 1 con un mensaje claro.
"""

from __future__ import annotations

import subprocess
import sys

import pytest

from telemetry.cli import main

# Lista canónica de subcomandos (D7).
SUBCOMMANDS = ["agent", "server", "manager", "worker", "beat", "api", "purge"]


def test_help_lists_all_subcommands(capsys: pytest.CaptureFixture[str]) -> None:
    # --help hace que argparse imprima y lance SystemExit(0).
    with pytest.raises(SystemExit) as excinfo:
        main(["--help"])
    assert excinfo.value.code == 0

    output = capsys.readouterr().out
    for command in SUBCOMMANDS:
        assert command in output


def test_version_flag(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(["--version"])
    assert excinfo.value.code == 0
    assert "telemetry" in capsys.readouterr().out


def test_unknown_subcommand_fails(capsys: pytest.CaptureFixture[str]) -> None:
    # Un comando inexistente debe fallar con código 2 (convención argparse).
    with pytest.raises(SystemExit) as excinfo:
        main(["no-existe"])
    assert excinfo.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_stub_subcommand_reports_not_implemented(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # En Fase 1 los subcomandos existen, parsean flags, pero la lógica real
    # todavía no está implementada. Deben salir con código 1.
    assert main(["agent", "--server", "127.0.0.1:9000"]) == 1
    err = capsys.readouterr().err
    assert "aún no implementado" in err or "Fase" in err


def test_python_module_entrypoint() -> None:
    # `python -m telemetry` debe funcionar igual que el console script.
    result = subprocess.run(
        [sys.executable, "-m", "telemetry", "--version"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert "telemetry" in result.stdout


# ---------------------------------------------------------------------------
# Fase 1: flags por subcomando
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argv", "expected_fragment"),
    [
        (["agent", "--help"], "--server"),
        (["agent", "--help"], "--interval"),
        (["server", "--help"], "--bind"),
        (["worker", "--help"], "--queue"),
        (["worker", "--help"], "--concurrency"),
        (["api", "--help"], "--host"),
        (["api", "--help"], "--port"),
        (["beat", "--help"], "--purge-days"),
        (["purge", "--help"], "--purge-days"),
        (["agent", "--help"], "--config"),
        (["agent", "--help"], "--auth-token"),
        (["agent", "--help"], "--redis-url"),
        (["agent", "--help"], "--db-path"),
    ],
)
def test_subcommand_help_shows_flags(
    capsys: pytest.CaptureFixture[str], argv: list[str], expected_fragment: str
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(argv)
    assert excinfo.value.code == 0
    assert expected_fragment in capsys.readouterr().out


def test_worker_queue_choices(capsys: pytest.CaptureFixture[str]) -> None:
    # --queue solo acepta processing|persistence.
    with pytest.raises(SystemExit) as excinfo:
        main(["worker", "--queue", "invalida"])
    assert excinfo.value.code == 2
    assert "invalid choice" in capsys.readouterr().err
