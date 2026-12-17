from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

try:
    import serial  # pip install pyserial
except ModuleNotFoundError:  # permite importar o pacote sem pyserial
    serial = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)


class SerialJSONReader:
    """Reads one JSON object per line from a serial port.

    Arduino should print one JSON per line, for example:
      {"sensor":"DHT11","t_c":23.1,"rh":45.2}
      {"sensor":"INA3221","channel_1":{"bus_voltage_v":...}, ...}
    """

    SENSOR_MODEL = "SERIAL_JSON"

    def __init__(self, config: dict[str, Any]) -> None:
        # Falha aqui e tratada pelo PayloadServer como "sensor indisponivel":
        # o servidor continua rodando e reporta o motivo, em vez de quebrar no
        # import do modulo.
        if serial is None:
            raise ModuleNotFoundError(
                "Dependencia ausente: 'pyserial'. No Raspberry Pi, instale com: "
                "pip3 install pyserial"
            )

        self.interval: float = float(config.get("interval", 1.0))

        port = config.get("port", "/dev/ttyUSB0")
        baud = int(config.get("baud_rate", 115200))
        timeout = float(config.get("timeout", 2.0))
        self.port = str(port)
        self._lines_received = 0
        self._valid_messages = 0
        self._invalid_lines = 0
        self._timeouts = 0
        self._consecutive_errors = 0
        self._last_valid_at: float | None = None
        self._last_read_at: float | None = None
        self._last_error_at: float | None = None
        self._last_error: str | None = None
        self._last_sample_sequence: int | None = None
        self._sequence_gaps = 0
        self._device_restarts = 0

        self._ser = serial.Serial(port, baudrate=baud, timeout=timeout)
        self._configured_port = str(port)
        self._baud = baud
        self._timeout = timeout
        self._reopen_after = int(config.get("reopen_after_timeouts", 3))
        self._reopen_cooldown_s = float(config.get("reopen_cooldown_s", 120.0))
        self._last_reopen_at = 0.0
        # Silencio maior que isso indica serial morta. Com o sketch publicando
        # a cada 1 s, o limiar cobre varias leituras perdidas sem reabrir a
        # porta (e resetar o sketch) por um timeout isolado.
        self._stall_after_s = float(config.get("stall_after_s", 0) or 0.0)
        if self._stall_after_s <= 0:
            self._stall_after_s = max(5.0 * timeout, 300.0)
        self._started_monotonic = time.monotonic()
        self._last_valid_monotonic: float | None = None
        logger.info("SerialJSONReader connected on %s @ %d baud.", port, baud)

    _interrupted = False

    def interrupt(self) -> None:
        """Desbloqueia uma leitura em andamento para o servidor encerrar logo.

        Sem isso, ``readline()`` so retorna apos ``timeout`` (dezenas de
        segundos) e o processo ignora o SIGTERM durante todo esse tempo.
        """
        self._interrupted = True
        cancel = getattr(self._ser, "cancel_read", None)
        if callable(cancel):
            try:
                cancel()
            except Exception:
                logger.debug("Ignoring serial cancel_read error", exc_info=True)

    def close(self) -> None:
        try:
            self._ser.close()
        except Exception:
            logger.debug("Ignoring serial close error", exc_info=True)

    def _candidate_ports(self) -> list[str]:
        """Portas provaveis, com ``by-id`` primeiro para sobreviver a ``ttyUSB0 -> ttyUSB1``."""
        candidates: list[str] = []
        by_id = Path("/dev/serial/by-id")
        if by_id.is_dir():
            candidates += sorted(str(item) for item in by_id.glob("usb-*"))
        if Path(self._configured_port).exists():
            candidates.append(self._configured_port)
        candidates += sorted(str(item) for item in Path("/dev").glob("ttyUSB*"))
        candidates += sorted(str(item) for item in Path("/dev").glob("ttyACM*"))

        seen: set[str] = set()
        unique: list[str] = []
        for candidate in candidates:
            if candidate not in seen:
                seen.add(candidate)
                unique.append(candidate)
        return unique

    def _maybe_reopen(self, force: bool = False) -> None:
        """Reabre a porta quando a serial parece morta, com cooldown.

        Um timeout isolado nao basta: com publicacao a cada 1 s, alguns
        timeouts seguidos ainda podem ser ruido. Reabre quando ha erro duro de
        I/O (``force``) ou quando passaram ``reopen_after_timeouts`` timeouts E
        o silencio ja superou ``stall_after_s``.
        """
        now = time.monotonic()
        if self._last_reopen_at > 0 and now - self._last_reopen_at < self._reopen_cooldown_s:
            return
        if not force:
            if self._consecutive_errors < self._reopen_after:
                return
            if self._stall_after_s > 0:
                reference = self._last_valid_monotonic
                if reference is None:
                    reference = self._started_monotonic
                if now - reference < self._stall_after_s:
                    return
        self._last_reopen_at = now
        self.reopen()

    def reopen(self) -> None:
        """Fecha e reabre a serial, aceitando reenumeracao do dispositivo USB.

        Sem isso, um unico timeout (Arduino resetado, ttyUSB renumerado) deixa o
        processo lendo para sempre de um handle morto. Abrir a porta tambem
        comuta o DTR e reinicia o sketch do Arduino.
        """
        try:
            self._ser.close()
        except Exception:
            logger.debug("Ignoring serial close error", exc_info=True)

        failures: list[str] = []
        for candidate in self._candidate_ports():
            try:
                self._ser = serial.Serial(candidate, baudrate=self._baud, timeout=self._timeout)
            except Exception as exc:
                failures.append(f"{candidate}: {exc}")
                continue
            self.port = candidate
            self._consecutive_errors = 0
            logger.warning("Porta serial reaberta em %s.", candidate)
            return

        logger.error(
            "Falha ao reabrir a serial (tentativas: %s).",
            "; ".join(failures) or "nenhum dispositivo encontrado",
        )

    def read(self) -> dict[str, Any]:
        try:
            line = self._ser.readline()
        except Exception:
            self._record_error("serial_exception")
            self._maybe_reopen(force=True)
            raise

        if not line and self._interrupted:
            # Leitura cancelada por ``interrupt()``: nao e falha da serial.
            raise TimeoutError("Serial read interrupted for shutdown.")

        if not line:
            self._timeouts += 1
            self._record_error("read_timeout")
            self._maybe_reopen()
            raise TimeoutError("No data received from Arduino serial (timeout).")

        self._lines_received += 1
        s = line.decode("utf-8", errors="replace").strip()
        if not s:
            self._invalid_lines += 1
            self._record_error("empty_line")
            raise ValueError("Empty line received from Arduino serial.")

        try:
            obj = json.loads(s)
        except json.JSONDecodeError as e:
            self._invalid_lines += 1
            self._record_error("invalid_json")
            raise ValueError(f"Invalid JSON from Arduino: {s!r}") from e

        if not isinstance(obj, dict):
            self._invalid_lines += 1
            self._record_error("json_not_object")
            raise ValueError(f"Expected JSON object (dict), got: {type(obj).__name__}")

        self._valid_messages += 1
        sequence = obj.get("sample_sequence")
        if isinstance(sequence, int) and not isinstance(sequence, bool):
            if self._last_sample_sequence is not None:
                if sequence > self._last_sample_sequence + 1:
                    self._sequence_gaps += sequence - self._last_sample_sequence - 1
                    self._record_error("sample_sequence_gap")
                elif sequence <= self._last_sample_sequence:
                    self._device_restarts += 1
                    self._record_error("sample_sequence_reset")
            self._last_sample_sequence = sequence
        self._consecutive_errors = 0
        self._last_valid_at = time.time()
        self._last_read_at = self._last_valid_at
        self._last_valid_monotonic = time.monotonic()
        return obj

    def _record_error(self, reason: str) -> None:
        self._consecutive_errors += 1
        self._last_error = reason
        self._last_error_at = time.time()

    def health_snapshot(self) -> dict[str, Any]:
        """Return serial framing/JSON counters without exposing raw bad lines."""
        port_open = bool(getattr(self._ser, "is_open", False))
        device_exists = Path(self.port).exists()
        reference = self._last_valid_monotonic
        if reference is None:
            reference = self._started_monotonic
        silent_for = time.monotonic() - reference
        stalled = self._stall_after_s > 0 and silent_for > self._stall_after_s
        # Timeouts entre janelas de agregacao sao normais e nao indicam falha;
        # o que importa e o silencio alem de stall_after_s e a qualidade dos
        # dados efetivamente recebidos.
        issue = (
            self._invalid_lines > 0
            or self._sequence_gaps > 0
            or self._device_restarts > 0
        )
        return {
            "status": (
                "degraded"
                if not port_open or not device_exists or stalled
                else "warning" if issue else "ok"
            ),
            "port": self.port,
            "device_exists": device_exists,
            "port_open": port_open,
            "silent_for_s": round(silent_for, 1),
            "stall_after_s": round(self._stall_after_s, 1),
            "lines_received": self._lines_received,
            "valid_messages": self._valid_messages,
            "invalid_lines": self._invalid_lines,
            "timeouts": self._timeouts,
            "sequence_gaps": self._sequence_gaps,
            "device_restarts": self._device_restarts,
            "last_sample_sequence": self._last_sample_sequence,
            "consecutive_errors": self._consecutive_errors,
            "last_read_at": self._last_read_at,
            "last_valid_at": self._last_valid_at,
            "last_error_at": self._last_error_at,
            "last_error": self._last_error,
        }