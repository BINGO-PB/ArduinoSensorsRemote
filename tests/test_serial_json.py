"""Tests for Arduino serial JSON integrity diagnostics."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from ArduinoSensorsStream.raspberry.payload.sensors.serial_json import SerialJSONReader


class FakeSerial:
    def __init__(self, lines: list[bytes]) -> None:
        self.lines = iter(lines)
        self.is_open = True

    def readline(self) -> bytes:
        return next(self.lines)


def make_reader(lines: list[bytes]) -> SerialJSONReader:
    reader = SerialJSONReader.__new__(SerialJSONReader)
    reader.port = str(Path(__file__).resolve())
    reader._ser = FakeSerial(lines)
    reader._configured_port = reader.port
    reader._baud = 115200
    reader._timeout = 5.0
    reader._reopen_after = 3
    reader._reopen_cooldown_s = 120.0
    reader._last_reopen_at = 0.0
    reader._stall_after_s = 0.0
    reader._started_monotonic = time.monotonic()
    reader._last_valid_monotonic = None
    reader._lines_received = 0
    reader._valid_messages = 0
    reader._invalid_lines = 0
    reader._timeouts = 0
    reader._consecutive_errors = 0
    reader._last_valid_at = None
    reader._last_read_at = None
    reader._last_error_at = None
    reader._last_error = None
    reader._last_sample_sequence = None
    reader._sequence_gaps = 0
    reader._device_restarts = 0
    return reader


def test_counts_valid_and_invalid_serial_json() -> None:
    reader = make_reader([b'{"sensor":"INA_CASE"}\n', b"{broken json}\n"])

    assert reader.read() == {"sensor": "INA_CASE"}
    with pytest.raises(ValueError, match="Invalid JSON"):
        reader.read()

    health = reader.health_snapshot()
    assert health["status"] == "warning"
    assert health["lines_received"] == 2
    assert health["valid_messages"] == 1
    assert health["invalid_lines"] == 1
    assert health["consecutive_errors"] == 1
    assert health["last_error"] == "invalid_json"
    assert health["last_valid_at"] is not None


def test_timeout_is_counted_and_next_valid_read_recovers() -> None:
    reader = make_reader([b"", b'{"sensor":"INA_CASE"}\n'])

    with pytest.raises(TimeoutError):
        reader.read()
    # Silencio curto nao degrada a serial: entre janelas ele e o normal.
    assert reader.health_snapshot()["status"] == "ok"
    assert reader.health_snapshot()["timeouts"] == 1

    reader.read()
    health = reader.health_snapshot()
    assert health["status"] == "ok"
    assert health["consecutive_errors"] == 0
    assert health["timeouts"] == 1
    assert health["valid_messages"] == 1


def test_long_silence_marks_serial_degraded() -> None:
    reader = make_reader([])
    reader._stall_after_s = 30.0
    reader._started_monotonic = time.monotonic() - 3600.0

    health = reader.health_snapshot()
    assert health["status"] == "degraded"
    assert health["silent_for_s"] >= 3600.0
    assert health["stall_after_s"] == pytest.approx(30.0)


def test_detects_missing_or_reset_arduino_sample_sequence() -> None:
    reader = make_reader(
        [
            b'{"sample_sequence":1}\n',
            b'{"sample_sequence":4}\n',
            b'{"sample_sequence":1}\n',
        ]
    )

    reader.read()
    reader.read()
    reader.read()

    health = reader.health_snapshot()
    assert health["status"] == "warning"
    assert health["sequence_gaps"] == 2
    assert health["device_restarts"] == 1
    assert health["last_sample_sequence"] == 1
    assert health["port_open"] is True
    assert health["device_exists"] is True


def test_reopens_port_after_repeated_timeouts() -> None:
    """Handle morto (ttyUSB renumerado, Arduino resetado) nao pode ser fatal."""
    reader = make_reader([b"", b"", b"", b'{"sensor":"INA_CASE"}\n'])
    reopens: list[int] = []
    reader.reopen = lambda: reopens.append(1)  # type: ignore[method-assign]

    for _ in range(3):
        with pytest.raises(TimeoutError):
            reader.read()

    assert reopens == [1]


def test_reopen_respects_cooldown() -> None:
    reader = make_reader([b""] * 6)
    reopens: list[int] = []
    reader.reopen = lambda: reopens.append(1)  # type: ignore[method-assign]
    reader._reopen_cooldown_s = 3600.0

    for _ in range(6):
        with pytest.raises(TimeoutError):
            reader.read()

    assert reopens == [1]


def test_interrupt_makes_blocked_read_return_quietly() -> None:
    reader = make_reader([b"", b'{"sensor":"INA_CASE"}\n'])
    reopens: list[int] = []
    reader.reopen = lambda: reopens.append(1)  # type: ignore[method-assign]

    reader.interrupt()

    with pytest.raises(TimeoutError, match="interrupted"):
        reader.read()
    assert reopens == []
