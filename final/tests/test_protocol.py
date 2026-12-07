"""Pruebas del protocolo NDJSON compartido (Fase 2, D4 y D13)."""

from __future__ import annotations

from typing import Any

import pytest

from telemetry.protocol import (
    PROTOCOL_VERSION,
    Framer,
    ProtocolError,
    decode,
    encode,
    validate_message,
)


def _message(message_type: str, **fields: Any) -> dict[str, Any]:
    return {"v": PROTOCOL_VERSION, "type": message_type, **fields}


def _hello() -> dict[str, Any]:
    return _message(
        "hello",
        agent_id="host-1",
        session_id="session-1",
        token="secret",
    )


def _heartbeat(seq: int = 1) -> dict[str, Any]:
    return _message(
        "heartbeat",
        agent_id="host-1",
        session_id="session-1",
        seq=seq,
        ts=1_700_000_000_000,
    )


def _ack() -> dict[str, Any]:
    return _message(
        "ack",
        agent_id="host-1",
        session_id="session-1",
        command_id="cmd-1",
        status="applied",
    )


def _metric() -> dict[str, Any]:
    return _message(
        "metric",
        agent_id="host-1",
        session_id="session-1",
        seq=1,
        ts=1_700_000_000_000,
        cpu=12.5,
        ram=40.0,
        disk=77,
    )


@pytest.mark.parametrize(
    "message",
    [
        _hello(),
        _message(
            "hello_ack",
            agent_id="host-1",
            session_id="session-1",
            interval=10,
            server_time=1_700_000_000_000,
        ),
        _metric(),
        _heartbeat(),
        _message(
            "control",
            agent_id="host-1",
            session_id="session-1",
            command_id="cmd-1",
            action="set_interval",
            interval=1,
        ),
        _ack(),
        _message("error", code="invalid_json", message="JSON inválido"),
    ],
)
def test_roundtrip(message: dict[str, Any]) -> None:
    encoded = encode(message)
    assert encoded.endswith(b"\n")
    assert decode(encoded) == message


def test_framer_reassembles_partial_line() -> None:
    framer = Framer()
    line = encode(_heartbeat(seq=7))

    assert framer.feed(line[:4]) == []
    assert framer.feed(line[4:17]) == []
    assert framer.pending_bytes > 0

    messages = framer.feed(line[17:])
    assert messages == [_heartbeat(seq=7)]
    assert framer.pending_bytes == 0


def test_framer_handles_multiple_lines_crlf_and_blank_lines() -> None:
    framer = Framer()
    data = encode(_heartbeat(seq=1)) + b"\r\n" + encode(_ack()).replace(b"\n", b"\r\n")

    messages = framer.feed(data)
    assert messages == [_heartbeat(seq=1), _ack()]


def test_framer_rejects_line_over_limit() -> None:
    framer = Framer(max_line_bytes=8)

    with pytest.raises(ProtocolError) as exc_info:
        framer.feed(b"123456789")

    assert exc_info.value.code == "line_too_long"
    assert framer.pending_bytes == 0


def test_framer_rejects_complete_line_over_limit() -> None:
    framer = Framer(max_line_bytes=8)

    with pytest.raises(ProtocolError) as exc_info:
        framer.feed(b"123456789\n")

    assert exc_info.value.code == "line_too_long"


def test_framer_requires_bytes() -> None:
    with pytest.raises(TypeError):
        Framer().feed("texto")  # type: ignore[arg-type]


def test_invalid_json() -> None:
    with pytest.raises(ProtocolError) as exc_info:
        decode(b'{"v":1,"type":"heartbeat"')

    assert exc_info.value.code == "invalid_json"


def test_empty_line() -> None:
    with pytest.raises(ProtocolError) as exc_info:
        decode(b"\r\n")

    assert exc_info.value.code == "empty_line"


def test_json_must_be_object() -> None:
    with pytest.raises(ProtocolError) as exc_info:
        decode(b"[]")

    assert exc_info.value.code == "invalid_message"


def test_missing_required_field() -> None:
    message = _metric()
    del message["disk"]

    with pytest.raises(ProtocolError) as exc_info:
        validate_message(message)

    assert exc_info.value.code == "missing_field"
    assert exc_info.value.field == "disk"


def test_unsupported_version() -> None:
    message = _heartbeat()
    message["v"] = 2

    with pytest.raises(ProtocolError) as exc_info:
        validate_message(message)

    assert exc_info.value.code == "unsupported_version"


def test_unknown_message_type() -> None:
    with pytest.raises(ProtocolError) as exc_info:
        validate_message(_message("unknown"))

    assert exc_info.value.code == "unknown_type"


def test_boolean_is_not_a_valid_sequence() -> None:
    message = _heartbeat()
    message["seq"] = True

    with pytest.raises(ProtocolError) as exc_info:
        validate_message(message)

    assert exc_info.value.code == "invalid_field"
    assert exc_info.value.field == "seq"


def test_ack_status_must_be_known() -> None:
    message = _ack()
    message["status"] = "maybe"

    with pytest.raises(ProtocolError) as exc_info:
        validate_message(message)

    assert exc_info.value.code == "invalid_field"
    assert exc_info.value.field == "status"


def test_hello_token_matches() -> None:
    assert validate_message(_hello(), expected_token="secret") == _hello()


def test_hello_token_mismatch() -> None:
    with pytest.raises(ProtocolError) as exc_info:
        validate_message(_hello(), expected_token="otro")

    assert exc_info.value.code == "invalid_token"


def test_error_to_message() -> None:
    error = ProtocolError("invalid_json", "JSON inválido", field="line")

    assert error.to_message() == {
        "v": PROTOCOL_VERSION,
        "type": "error",
        "code": "invalid_json",
        "message": "JSON inválido",
        "field": "line",
    }
