"""Protocolo NDJSON compartido por agente y servidor (Fase 2, D4 y D13).

El contrato es simple: un objeto JSON por línea, UTF-8, con ``v: 1``. TCP es
un flujo de bytes sin mensajes, así que el receptor usa :class:`Framer` para
reconstruir líneas completas aunque lleguen partidas.

Este módulo es intencionalmente independiente de asyncio, Celery, Redis y
Postgres: solo define mensajes, validación y framing.
"""

from __future__ import annotations

import hmac
import json
from collections.abc import Mapping
from typing import Any

PROTOCOL_VERSION = 1
MAX_LINE_BYTES = 64 * 1024

MESSAGE_TYPES = frozenset(
    {"hello", "hello_ack", "metric", "heartbeat", "control", "ack", "error"}
)

_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "hello": ("agent_id", "session_id", "token"),
    "hello_ack": ("agent_id", "session_id"),
    "metric": ("agent_id", "session_id", "seq", "ts", "cpu", "ram", "disk"),
    "heartbeat": ("agent_id", "session_id", "seq", "ts"),
    "control": ("agent_id", "session_id", "command_id", "action", "interval"),
    "ack": ("agent_id", "session_id", "command_id", "status"),
    "error": ("code", "message"),
}

_STRING_FIELDS = {
    "agent_id",
    "session_id",
    "token",
    "command_id",
    "action",
    "status",
    "code",
    "message",
    "reason",
}
_INT_FIELDS = {"seq", "ts", "interval", "server_time"}
_NUMBER_FIELDS = {"cpu", "ram", "disk"}

_ACK_STATUSES = frozenset({"applied", "rejected"})


class ProtocolError(ValueError):
    """Error de protocolo con código estable para responder un mensaje ``error``."""

    def __init__(self, code: str, message: str, *, field: str | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.field = field

    def to_message(self) -> dict[str, Any]:
        """Devuelve el mensaje ``error`` que el servidor puede enviar al cliente."""
        payload: dict[str, Any] = {
            "v": PROTOCOL_VERSION,
            "type": "error",
            "code": self.code,
            "message": self.message,
        }
        if self.field is not None:
            payload["field"] = self.field
        return payload


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _require_field(message: Mapping[str, Any], field: str) -> Any:
    if field not in message:
        raise ProtocolError("missing_field", f"campo requerido: {field}", field=field)
    return message[field]


def _validate_field_type(field: str, value: Any) -> None:
    if field in _STRING_FIELDS:
        if not isinstance(value, str):
            raise ProtocolError(
                "invalid_field", f"{field} debe ser string", field=field
            )
        if field in {"agent_id", "session_id", "token"} and not value:
            raise ProtocolError(
                "invalid_field", f"{field} no puede estar vacío", field=field
            )
        return

    if field in _INT_FIELDS:
        if not _is_int(value):
            raise ProtocolError(
                "invalid_field", f"{field} debe ser entero", field=field
            )
        if field in {"seq", "ts"} and value < 0:
            raise ProtocolError(
                "invalid_field", f"{field} no puede ser negativo", field=field
            )
        if field == "interval" and value <= 0:
            raise ProtocolError(
                "invalid_field", f"{field} debe ser mayor que cero", field=field
            )
        return

    if field in _NUMBER_FIELDS and not _is_number(value):
        raise ProtocolError("invalid_field", f"{field} debe ser numérico", field=field)


def _validate_hello_token(message: Mapping[str, Any], expected_token: str | None) -> None:
    if message.get("type") != "hello" or expected_token is None:
        return

    token = message["token"]
    if not hmac.compare_digest(token.encode("utf-8"), expected_token.encode("utf-8")):
        raise ProtocolError("invalid_token", "token inválido", field="token")


def validate_message(
    message: Mapping[str, Any], *, expected_token: str | None = None
) -> dict[str, Any]:
    """Valida versión, tipo, campos requeridos y tipos; devuelve una copia."""
    if not isinstance(message, Mapping):
        raise ProtocolError("invalid_message", "se esperaba un objeto JSON")

    payload = dict(message)

    version = _require_field(payload, "v")
    if not _is_int(version) or version != PROTOCOL_VERSION:
        raise ProtocolError(
            "unsupported_version",
            f"versión de protocolo no soportada: {version!r}",
            field="v",
        )

    message_type = _require_field(payload, "type")
    if not isinstance(message_type, str):
        raise ProtocolError("invalid_field", "type debe ser string", field="type")
    if message_type not in MESSAGE_TYPES:
        raise ProtocolError(
            "unknown_type", f"tipo de mensaje desconocido: {message_type}", field="type"
        )

    for field in _REQUIRED_FIELDS[message_type]:
        _validate_field_type(field, _require_field(payload, field))

    for field, value in payload.items():
        if field in {"v", "type"} or field in _REQUIRED_FIELDS[message_type]:
            continue
        if field in _STRING_FIELDS or field in _INT_FIELDS or field in _NUMBER_FIELDS:
            _validate_field_type(field, value)

    if message_type == "ack" and payload["status"] not in _ACK_STATUSES:
        raise ProtocolError(
            "invalid_field",
            "status debe ser 'applied' o 'rejected'",
            field="status",
        )

    _validate_hello_token(payload, expected_token)
    return payload


def encode(message: Mapping[str, Any], *, expected_token: str | None = None) -> bytes:
    """Valida y serializa un mensaje como una línea NDJSON terminada en ``\\n``."""
    payload = validate_message(message, expected_token=expected_token)
    line = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"{line}\n".encode("utf-8")


def decode(line: bytes | bytearray | memoryview | str) -> dict[str, Any]:
    """Decodifica y valida una línea NDJSON (sin exigir que termine en ``\\n``)."""
    if isinstance(line, str):
        text = line
    else:
        try:
            text = bytes(line).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolError("invalid_encoding", "la línea no es UTF-8 válido") from exc

    text = text.rstrip("\r\n")
    if not text.strip():
        raise ProtocolError("empty_line", "la línea está vacía")

    try:
        message = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ProtocolError(
            "invalid_json", f"JSON inválido en posición {exc.pos}: {exc.msg}"
        ) from exc

    if not isinstance(message, dict):
        raise ProtocolError("invalid_message", "se esperaba un objeto JSON")
    return validate_message(message)


class Framer:
    """Reconstruye mensajes NDJSON a partir de fragmentos TCP arbitrarios."""

    def __init__(self, max_line_bytes: int = MAX_LINE_BYTES) -> None:
        if max_line_bytes <= 0:
            raise ValueError("max_line_bytes debe ser mayor que cero")
        self.max_line_bytes = max_line_bytes
        self._buffer = bytearray()

    @property
    def pending_bytes(self) -> int:
        """Bytes de una línea incompleta que todavía están en el buffer."""
        return len(self._buffer)

    def reset(self) -> None:
        """Descarta cualquier línea incompleta pendiente."""
        self._buffer.clear()

    def feed(self, data: bytes | bytearray | memoryview) -> list[dict[str, Any]]:
        """Agrega bytes y devuelve todas las líneas completas y válidas."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("feed() espera bytes")

        self._buffer.extend(data)
        messages: list[dict[str, Any]] = []

        while True:
            newline = self._buffer.find(b"\n")
            if newline < 0:
                break

            if newline > self.max_line_bytes:
                self._buffer.clear()
                raise ProtocolError(
                    "line_too_long",
                    f"la línea supera el límite de {self.max_line_bytes} bytes",
                )

            raw = bytes(self._buffer[:newline])
            del self._buffer[: newline + 1]
            if raw.endswith(b"\r"):
                raw = raw[:-1]
            if not raw.strip():
                continue
            messages.append(decode(raw))

        if len(self._buffer) > self.max_line_bytes:
            self._buffer.clear()
            raise ProtocolError(
                "line_too_long",
                f"la línea supera el límite de {self.max_line_bytes} bytes",
            )

        return messages


__all__ = [
    "MAX_LINE_BYTES",
    "MESSAGE_TYPES",
    "PROTOCOL_VERSION",
    "Framer",
    "ProtocolError",
    "decode",
    "encode",
    "validate_message",
]
