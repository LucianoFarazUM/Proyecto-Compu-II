"""Carga y resolución de configuración (Fase 1, decisión D7).

Precedencia acordada:
    CLI > variables de entorno (TELEMETRY_*) > archivo TOML > defaults

La idea es que cada capa solo sobreescribe valores que el usuario especificó
explícitamente. Así un default nunca "pisa" a un valor que vino del TOML, y un
flag de CLI siempre gana.

Este módulo NO parsea argv: recibe un ``argparse.Namespace`` ya parseado.
Tampoco importa el servidor/worker/etc.; solo produce un objeto ``Settings`` que
las otras fases consumen.
"""

from __future__ import annotations

import argparse
import os
import tomllib
from dataclasses import MISSING, asdict, dataclass, field, fields
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Defaults centralizados
# ---------------------------------------------------------------------------
# Tener los defaults en un solo lugar evita que CLI, TOML y env "inventen"
# valores distintos. Los tests de precedencia dependen de estos números.

DEFAULT_REDIS_URL = "redis://localhost:6379/0"
DEFAULT_DB_URL = "postgresql://telemetry:telemetry@localhost:5432/telemetry"
DEFAULT_AUTH_TOKEN = ""  # vacío = no configurado; el server puede rechazarlo
DEFAULT_BIND = "0.0.0.0:9000"
DEFAULT_API_HOST = "0.0.0.0"
DEFAULT_API_PORT = 8000

DEFAULT_INTERVAL_NORMAL = 10
DEFAULT_INTERVAL_INTENSIVE = 1
DEFAULT_TRIGGER_THRESHOLD = 90.0
DEFAULT_TRIGGER_SUSTAIN = 5
DEFAULT_RECOVER_THRESHOLD = 75.0
DEFAULT_RECOVER_SUSTAIN = 30
DEFAULT_MIN_DWELL = 30
DEFAULT_MAX_INTENSIVE_AGENTS = 10

DEFAULT_PURGE_DAYS = 7
DEFAULT_LOG_LEVEL = "INFO"


# ---------------------------------------------------------------------------
# Dataclasses de configuración
# ---------------------------------------------------------------------------
# Separamos en secciones para reflejar el TOML ( [server], [control], ... )
# pero también exponemos campos planos cómodos (settings.redis_url). La función
# `load_settings` se encarga de aplanar/estructurar.


@dataclass(slots=True)
class ControlSettings:
    """Parámetros de la política de histéresis (D5)."""

    interval_normal: int = DEFAULT_INTERVAL_NORMAL
    interval_intensive: int = DEFAULT_INTERVAL_INTENSIVE
    trigger_threshold: float = DEFAULT_TRIGGER_THRESHOLD
    trigger_sustain: int = DEFAULT_TRIGGER_SUSTAIN
    recover_threshold: float = DEFAULT_RECOVER_THRESHOLD
    recover_sustain: int = DEFAULT_RECOVER_SUSTAIN
    min_dwell: int = DEFAULT_MIN_DWELL
    max_intensive_agents: int = DEFAULT_MAX_INTENSIVE_AGENTS


@dataclass(slots=True)
class RetentionSettings:
    """Retención/purga (D8)."""

    purge_days: int = DEFAULT_PURGE_DAYS


@dataclass(slots=True)
class Settings:
    """Configuración resuelta del proceso.

    Contiene todos los valores que cualquier subcomando puede necesitar. No
    todos los campos aplican a todos los comandos (p.ej. ``bind`` es de
    server), pero tener un objeto único simplifica el wiring en Fase 1.
    """

    # Infraestructura compartida
    redis_url: str = DEFAULT_REDIS_URL
    db_url: str = DEFAULT_DB_URL
    auth_token: str = DEFAULT_AUTH_TOKEN
    log_level: str = DEFAULT_LOG_LEVEL

    # Receptor / agente
    bind: str = DEFAULT_BIND
    server: str = ""  # destino del agente, ej. "10.0.0.5:9000"
    agent_id: str = ""
    interval: int = DEFAULT_INTERVAL_NORMAL

    # API
    api_host: str = DEFAULT_API_HOST
    api_port: int = DEFAULT_API_PORT

    # Worker Celery
    queue: str = ""
    concurrency: int = 1

    # Secciones anidadas (también accesibles como settings.control.*)
    control: ControlSettings = field(default_factory=ControlSettings)
    retention: RetentionSettings = field(default_factory=RetentionSettings)

    # Metadata útil para debugging/auditoría (no viene del usuario).
    config_path: str | None = None


# ---------------------------------------------------------------------------
# Helpers de conversión
# ---------------------------------------------------------------------------
# Las env vars y el CLI llegan como strings; el TOML ya trae tipos nativos.
# Convertimos con funciones explícitas para dar errores claros.


class ConfigError(ValueError):
    """Error de configuración (tipo inválido, archivo roto, etc.)."""


def _as_int(name: str, value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name}: se esperaba entero, llegó {value!r}") from exc


def _as_float(name: str, value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name}: se esperaba número, llegó {value!r}") from exc


def _as_str(name: str, value: Any) -> str:
    if value is None:
        raise ConfigError(f"{name}: no puede ser nulo")
    return str(value)


# Mapa: nombre de campo plano -> (convertidor, clave env).
# Solo campos escalares planos; las secciones control/retention se tratan aparte.
_ENV_MAP: dict[str, tuple[Any, str]] = {
    "redis_url": (_as_str, "TELEMETRY_REDIS_URL"),
    "db_url": (_as_str, "TELEMETRY_DB_URL"),
    "auth_token": (_as_str, "TELEMETRY_AUTH_TOKEN"),
    "log_level": (_as_str, "TELEMETRY_LOG_LEVEL"),
    "bind": (_as_str, "TELEMETRY_BIND"),
    "server": (_as_str, "TELEMETRY_SERVER"),
    "agent_id": (_as_str, "TELEMETRY_AGENT_ID"),
    "interval": (_as_int, "TELEMETRY_INTERVAL"),
    "api_host": (_as_str, "TELEMETRY_API_HOST"),
    "api_port": (_as_int, "TELEMETRY_API_PORT"),
    "queue": (_as_str, "TELEMETRY_QUEUE"),
    "concurrency": (_as_int, "TELEMETRY_CONCURRENCY"),
}

_CONTROL_ENV_MAP: dict[str, tuple[Any, str]] = {
    "interval_normal": (_as_int, "TELEMETRY_INTERVAL_NORMAL"),
    "interval_intensive": (_as_int, "TELEMETRY_INTERVAL_INTENSIVE"),
    "trigger_threshold": (_as_float, "TELEMETRY_TRIGGER_THRESHOLD"),
    "trigger_sustain": (_as_int, "TELEMETRY_TRIGGER_SUSTAIN"),
    "recover_threshold": (_as_float, "TELEMETRY_RECOVER_THRESHOLD"),
    "recover_sustain": (_as_int, "TELEMETRY_RECOVER_SUSTAIN"),
    "min_dwell": (_as_int, "TELEMETRY_MIN_DWELL"),
    "max_intensive_agents": (_as_int, "TELEMETRY_MAX_INTENSIVE_AGENTS"),
}

_RETENTION_ENV_MAP: dict[str, tuple[Any, str]] = {
    "purge_days": (_as_int, "TELEMETRY_PURGE_DAYS"),
}


# ---------------------------------------------------------------------------
# Capas de carga
# ---------------------------------------------------------------------------


def _load_toml(path: str | Path | None) -> dict[str, Any]:
    """Lee un TOML y devuelve un dict (vacío si no hay archivo).

    Si ``path`` es None, intenta ``./config.toml`` solo si existe; no es error
    que falte. Si el usuario pasó ``--config`` explícito y no existe, sí es
    error: pidió algo concreto.
    """
    if path is None:
        candidate = Path("config.toml")
        if not candidate.is_file():
            return {}
        path = candidate
    else:
        path = Path(path)
        if not path.is_file():
            raise ConfigError(f"archivo de configuración no encontrado: {path}")

    try:
        with path.open("rb") as fh:
            data = tomllib.load(fh)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"TOML inválido en {path}: {exc}") from exc
    except OSError as exc:
        raise ConfigError(f"no se pudo leer {path}: {exc}") from exc

    # Guardamos la ruta resuelta para que Settings.config_path sea útil.
    data["__config_path__"] = str(path.resolve())
    return data


def _env_overrides() -> dict[str, Any]:
    """Extrae overrides desde TELEMETRY_* presentes en el entorno.

    Solo devuelve claves que están *definidas* en el entorno. Una var ausente
    no significa "vacío", significa "no tocar lo que vino de TOML/default".
    """
    out: dict[str, Any] = {}

    for field_name, (caster, env_name) in _ENV_MAP.items():
        if env_name in os.environ:
            out[field_name] = caster(env_name, os.environ[env_name])

    control: dict[str, Any] = {}
    for field_name, (caster, env_name) in _CONTROL_ENV_MAP.items():
        if env_name in os.environ:
            control[field_name] = caster(env_name, os.environ[env_name])
    if control:
        out["control"] = control

    retention: dict[str, Any] = {}
    for field_name, (caster, env_name) in _RETENTION_ENV_MAP.items():
        if env_name in os.environ:
            retention[field_name] = caster(env_name, os.environ[env_name])
    if retention:
        out["retention"] = retention

    return out


def _toml_to_settings_dict(toml: dict[str, Any]) -> dict[str, Any]:
    """Traduce la estructura TOML (con secciones) a claves de Settings."""
    out: dict[str, Any] = {}

    # Claves planas en la raíz del TOML.
    for key in ("redis_url", "db_url", "auth_token", "log_level", "agent_id"):
        if key in toml:
            out[key] = toml[key]
    # Compatibilidad: db_path (SQLite legacy) -> db_url.
    if "db_url" not in out and "db_path" in toml:
        out["db_url"] = toml["db_path"]

    server = toml.get("server")
    if isinstance(server, dict) and "bind" in server:
        out["bind"] = server["bind"]

    control = toml.get("control")
    if isinstance(control, dict):
        out["control"] = {k: v for k, v in control.items() if k in _CONTROL_ENV_MAP}

    retention = toml.get("retention")
    if isinstance(retention, dict):
        out["retention"] = {
            k: v for k, v in retention.items() if k in _RETENTION_ENV_MAP
        }

    if "__config_path__" in toml:
        out["config_path"] = toml["__config_path__"]

    return out


def _cli_overrides(args: argparse.Namespace | None) -> dict[str, Any]:
    """Convierte flags de CLI presentes en overrides.

    Regla clave: solo incluimos un campo si el usuario lo pasó *explícitamente*.
    Por eso en cli.py definimos defaults=None para flags opcionales: si quedó en
    None, no tocamos lo que vino de env/TOML/default.
    """
    if args is None:
        return {}
    out: dict[str, Any] = {}

    # Mapeo directo flag -> campo Settings.
    direct = [
        "redis_url",
        "db_url",
        "auth_token",
        "log_level",
        "bind",
        "server",
        "agent_id",
        "interval",
        "api_host",
        "api_port",
        "queue",
        "concurrency",
    ]
    for name in direct:
        value = getattr(args, name, None)
        if value is not None:
            out[name] = value

    # `--host/--port` del comando api se mapean a api_host/api_port.
    if getattr(args, "host", None) is not None:
        out["api_host"] = args.host
    if getattr(args, "port", None) is not None:
        out["api_port"] = args.port

    # Flags de control expuestos en CLI (si se agregan).
    control: dict[str, Any] = {}
    for name in _CONTROL_ENV_MAP:
        value = getattr(args, name, None)
        if value is not None:
            control[name] = value
    if control:
        out["control"] = control

    retention: dict[str, Any] = {}
    for name in _RETENTION_ENV_MAP:
        value = getattr(args, name, None)
        if value is not None:
            retention[name] = value
    if retention:
        out["retention"] = retention

    return out


def _merge_dict(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Merge superficial, pero recursivo para secciones dict (control/retention)."""
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = {**merged[key], **value}
        else:
            merged[key] = value
    return merged


# ---------------------------------------------------------------------------
# API pública
# ---------------------------------------------------------------------------


def load_settings(
    args: argparse.Namespace | None = None,
    *,
    environ: dict[str, str] | os._Environ[str] | None = None,
) -> Settings:
    """Resuelve la configuración final aplicando la precedencia D7.

    Args:
        args: Namespace de argparse (puede ser None).
        environ: mapeo de entorno; por defecto ``os.environ``. Se acepta para
            facilitar tests sin monkeypatch global, aunque monkeypatch también
            sirve.

    Returns:
        ``Settings`` completamente poblado.
    """
    env = os.environ if environ is None else environ

    # 1) Defaults: los da el dataclass.
    settings = Settings()

    # 2) TOML (archivo). --config en CLI tiene prioridad para elegir archivo;
    #    si no, se busca config.toml en cwd.
    config_path = getattr(args, "config", None) if args is not None else None
    toml_data = _load_toml(config_path)
    toml_dict = _toml_to_settings_dict(toml_data)
    settings = _apply_dict(settings, toml_dict)

    # 3) Env vars. Usamos un contexto temporal si nos pasaron un environ custom.
    if environ is None:
        env_dict = _env_overrides()
    else:
        old = os.environ
        try:
            os.environ = environ  # type: ignore[assignment]
            env_dict = _env_overrides()
        finally:
            os.environ = old
    settings = _apply_dict(settings, env_dict)

    # 4) CLI. Gana sobre todo.
    cli_dict = _cli_overrides(args)
    settings = _apply_dict(settings, cli_dict)

    return settings


def _apply_dict(settings: Settings, data: dict[str, Any]) -> Settings:
    """Aplica un dict de overrides sobre una instancia de Settings.

    No mutamos el original para mantener la función predecible y fácil de
    testear; dataclasses pequeñas, el costo es irrelevante.
    """
    # Campos planos.
    for name in (
        "redis_url",
        "db_url",
        "auth_token",
        "log_level",
        "bind",
        "server",
        "agent_id",
        "interval",
        "api_host",
        "api_port",
        "queue",
        "concurrency",
        "config_path",
    ):
        if name in data:
            setattr(settings, name, data[name])

    # Sección control.
    if "control" in data and isinstance(data["control"], dict):
        for k, v in data["control"].items():
            if hasattr(settings.control, k):
                setattr(settings.control, k, v)

    # Sección retention.
    if "retention" in data and isinstance(data["retention"], dict):
        for k, v in data["retention"].items():
            if hasattr(settings.retention, k):
                setattr(settings.retention, k, v)

    return settings


def settings_as_log_dict(settings: Settings) -> dict[str, Any]:
    """Representación segura para logs: enmascara el token.

    NUNCA loguear settings.auth_token en claro; el token es un secreto.
    """
    token = settings.auth_token
    masked = "<empty>" if not token else f"<set:{len(token)} chars>"

    return {
        "redis_url": settings.redis_url,
        "db_url": settings.db_url,
        "auth_token": masked,
        "log_level": settings.log_level,
        "bind": settings.bind,
        "server": settings.server,
        "agent_id": settings.agent_id,
        "interval": settings.interval,
        "api_host": settings.api_host,
        "api_port": settings.api_port,
        "queue": settings.queue,
        "concurrency": settings.concurrency,
        "control": asdict(settings.control),
        "retention": asdict(settings.retention),
        "config_path": settings.config_path,
    }
