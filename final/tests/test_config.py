"""Pruebas de precedencia de configuración (Fase 1, D7).

La regla es: CLI > env (TELEMETRY_*) > archivo TOML > defaults.
Cada test aísla una capa o verifica que una capa superior pisa a la inferior.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pytest

from telemetry.config import (
    DEFAULT_API_HOST,
    DEFAULT_API_PORT,
    DEFAULT_BIND,
    DEFAULT_DB_URL,
    DEFAULT_INTERVAL_NORMAL,
    DEFAULT_LOG_LEVEL,
    DEFAULT_PURGE_DAYS,
    DEFAULT_REDIS_URL,
    ConfigError,
    load_settings,
    settings_as_log_dict,
)


def _ns(**kwargs: object) -> argparse.Namespace:
    """Helper: Namespace con defaults None (como lo haría argparse sin flags)."""
    return argparse.Namespace(**kwargs)


# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------


def test_defaults_without_any_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Aislamos el cwd para que no encuentre un config.toml real del repo.
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TELEMETRY_REDIS_URL", raising=False)
    monkeypatch.delenv("TELEMETRY_DB_URL", raising=False)
    monkeypatch.delenv("TELEMETRY_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TELEMETRY_BIND", raising=False)
    monkeypatch.delenv("TELEMETRY_LOG_LEVEL", raising=False)
    monkeypatch.delenv("TELEMETRY_PURGE_DAYS", raising=False)

    s = load_settings(_ns())
    assert s.redis_url == DEFAULT_REDIS_URL
    assert s.db_url == DEFAULT_DB_URL
    assert s.auth_token == ""
    assert s.bind == DEFAULT_BIND
    assert s.log_level == DEFAULT_LOG_LEVEL
    assert s.api_host == DEFAULT_API_HOST
    assert s.api_port == DEFAULT_API_PORT
    assert s.control.interval_normal == DEFAULT_INTERVAL_NORMAL
    assert s.retention.purge_days == DEFAULT_PURGE_DAYS


# ---------------------------------------------------------------------------
# TOML
# ---------------------------------------------------------------------------


def test_toml_overrides_defaults(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        'redis_url = "redis://toml:6379/1"\n'
        'db_url = "postgresql://toml:5432/toml"\n'
        'auth_token = "tok-toml"\n'
        "\n"
        "[server]\n"
        'bind = "127.0.0.1:7000"\n'
        "\n"
        "[control]\n"
        "interval_normal = 20\n"
        "interval_intensive = 2\n"
        "trigger_threshold = 80\n"
        "\n"
        "[retention]\n"
        "purge_days = 3\n",
        encoding="utf-8",
    )

    s = load_settings(_ns(config=str(cfg)))
    assert s.redis_url == "redis://toml:6379/1"
    assert s.db_url == "postgresql://toml:5432/toml"
    assert s.auth_token == "tok-toml"
    assert s.bind == "127.0.0.1:7000"
    assert s.control.interval_normal == 20
    assert s.control.interval_intensive == 2
    assert s.control.trigger_threshold == 80.0
    assert s.retention.purge_days == 3
    assert s.config_path == str(cfg.resolve())


def test_missing_explicit_config_is_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="no encontrado"):
        load_settings(_ns(config=str(tmp_path / "no-existe.toml")))


def test_invalid_toml_is_error(tmp_path: Path) -> None:
    cfg = tmp_path / "bad.toml"
    cfg.write_text("esto = [no cierra", encoding="utf-8")
    with pytest.raises(ConfigError, match="TOML inválido"):
        load_settings(_ns(config=str(cfg)))


def test_legacy_db_path_toml_maps_to_db_url(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text('db_path = "postgresql://legacy:5432/db"\n', encoding="utf-8")
    s = load_settings(_ns(config=str(cfg)))
    assert s.db_url == "postgresql://legacy:5432/db"


# ---------------------------------------------------------------------------
# Env vars
# ---------------------------------------------------------------------------


def test_env_overrides_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        'redis_url = "redis://toml:6379/1"\ndb_url = "postgresql://toml:5432/toml"\n',
        encoding="utf-8",
    )

    monkeypatch.setenv("TELEMETRY_REDIS_URL", "redis://env:6379/2")
    monkeypatch.setenv("TELEMETRY_DB_URL", "postgresql://env:5432/env")
    monkeypatch.setenv("TELEMETRY_AUTH_TOKEN", "tok-env")
    monkeypatch.setenv("TELEMETRY_BIND", "0.0.0.0:7777")
    monkeypatch.setenv("TELEMETRY_PURGE_DAYS", "14")

    s = load_settings(_ns(config=str(cfg)))
    assert s.redis_url == "redis://env:6379/2"
    assert s.db_url == "postgresql://env:5432/env"
    assert s.auth_token == "tok-env"
    assert s.bind == "0.0.0.0:7777"
    assert s.retention.purge_days == 14


# ---------------------------------------------------------------------------
# CLI (máxima precedencia)
# ---------------------------------------------------------------------------


def test_cli_overrides_env_and_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        'redis_url = "redis://toml:6379/1"\n[server]\nbind="1.1.1.1:1"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("TELEMETRY_REDIS_URL", "redis://env:6379/2")
    monkeypatch.setenv("TELEMETRY_BIND", "2.2.2.2:2")

    args = _ns(
        config=str(cfg),
        redis_url="redis://cli:6379/3",
        bind="3.3.3.3:3",
        db_url="postgresql://cli:5432/cli",
        auth_token="tok-cli",
    )
    s = load_settings(args)
    assert s.redis_url == "redis://cli:6379/3"
    assert s.bind == "3.3.3.3:3"
    assert s.db_url == "postgresql://cli:5432/cli"
    assert s.auth_token == "tok-cli"


def test_cli_none_does_not_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Simula un flag no pasado: debe quedar el valor del env, no None.
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TELEMETRY_REDIS_URL", "redis://env:6379/2")
    s = load_settings(_ns(redis_url=None))
    assert s.redis_url == "redis://env:6379/2"


# ---------------------------------------------------------------------------
# Seguridad / representación
# ---------------------------------------------------------------------------


def test_settings_as_log_dict_masks_token() -> None:
    s = load_settings(_ns(auth_token="super-secreto"))
    safe = settings_as_log_dict(s)
    assert safe["auth_token"] != "super-secreto"
    assert "super-secreto" not in str(safe)
    assert "set" in safe["auth_token"]

    s2 = load_settings(_ns(auth_token=""))
    assert settings_as_log_dict(s2)["auth_token"] == "<empty>"
