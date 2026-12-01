"""Pruebas de humo del esqueleto de la CLI (Fase 0).

No prueban lógica de negocio (todavía no existe): verifican que el paquete se
instala, que ``telemetry``/``python -m telemetry`` responden y que la ayuda
lista todos los subcomandos esperados.
"""

from __future__ import annotations

import subprocess
import sys

import pytest

from telemetry.cli import SUBCOMMANDS, main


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
    # En Fase 0 los subcomandos existen pero avisan que faltan implementarse.
    assert main(["agent"]) == 1
    assert "fases posteriores" in capsys.readouterr().err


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
