"""DHT11 temperature and humidity sensor reader using pyfirmata2."""

from __future__ import annotations

import logging
import time
from typing import Any

logger = logging.getLogger(__name__)

_BIT_ONE_THRESHOLD_S = 28e-6  # DHT11 bit HIGH duration threshold: >28 µs means bit=1


class DHT11Reader:
    """Read temperature and humidity from a DHT11 sensor via pyfirmata2.

    The DHT11 does not have native Firmata support; readings are obtained by
    toggling the digital pin and timing the response pulse (bit-bang).  For
    production use consider a dedicated Firmata plugin or a direct GPIO read
    via RPi.GPIO / Adafruit_DHT on the Raspberry Pi itself.  This
    implementation uses pyfirmata2 digital I/O as a reference baseline.

    Args:
        board: An initialised ``pyfirmata2.Arduino`` board instance.
        config: The ``[sensors.dht11]`` configuration section.
    """

    SENSOR_MODEL = "DHT11"

    def __init__(self, board: Any, config: dict[str, Any]) -> None:
        self._board = board
        self._pin_number: int = int(config.get("pin", 4))
        self.interval: float = float(config.get("interval", 2.0))
        self._pin = board.get_pin(f"d:{self._pin_number}:o")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def read(self) -> dict[str, float | None]:
        """Return the latest temperature and humidity reading.

        Returns:
            Dictionary with keys ``"temperature_c"`` and ``"humidity_pct"``.
            Values are ``None`` when the sensor did not respond.
        """
        try:
            raw = self._read_raw()
            return {
                "sensor": self.SENSOR_MODEL,
                "pin": self._pin_number,
                "temperature_c": raw.get("temperature_c"),
                "humidity_pct": raw.get("humidity_pct"),
            }
        except Exception as exc:  # pragma: no cover – hardware-dependent
            logger.warning("DHT11 read error on pin %d: %s", self._pin_number, exc)
            return {
                "sensor": self.SENSOR_MODEL,
                "pin": self._pin_number,
                "temperature_c": None,
                "humidity_pct": None,
            }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_raw(self) -> dict[str, float]:
        """Perform a single read cycle.

        This sends a start signal on the digital pin and reads back the
        40-bit payload (8-bit humidity integer, 8-bit humidity decimal,
        8-bit temperature integer, 8-bit temperature decimal, 8-bit checksum).
        """
        # Send start signal: pull low for ≥18 ms then release
        self._pin.write(0)
        time.sleep(0.02)
        self._pin = self._board.get_pin(f"d:{self._pin_number}:i")
        time.sleep(0.00004)  # wait for sensor response (40 µs)

        bits: list[int] = []
        for _ in range(40):
            # Wait for HIGH
            timeout = time.monotonic() + 0.001
            while self._pin.read() == 0:
                if time.monotonic() > timeout:
                    raise TimeoutError("DHT11 timeout waiting for HIGH")
            t_high_start = time.monotonic()
            timeout = time.monotonic() + 0.001
            while self._pin.read() == 1:
                if time.monotonic() > timeout:
                    raise TimeoutError("DHT11 timeout waiting for LOW")
            # >28 µs → bit is 1, else 0
            bits.append(1 if (time.monotonic() - t_high_start) > _BIT_ONE_THRESHOLD_S else 0)

        # Restore pin to output mode for next read
        self._pin = self._board.get_pin(f"d:{self._pin_number}:o")
        self._pin.write(1)

        if len(bits) != 40:
            raise ValueError(f"Expected 40 bits, got {len(bits)}")

        def bits_to_byte(b: list[int]) -> int:
            result = 0
            for bit in b:
                result = (result << 1) | bit
            return result

        humidity_int = bits_to_byte(bits[0:8])
        temperature_int = bits_to_byte(bits[16:24])
        checksum = bits_to_byte(bits[32:40])
        expected = (humidity_int + bits_to_byte(bits[8:16]) +
                    temperature_int + bits_to_byte(bits[24:32])) & 0xFF
        if checksum != expected:
            raise ValueError(
                f"DHT11 checksum mismatch: got {checksum}, expected {expected}"
            )

        return {
            "temperature_c": float(temperature_int),
            "humidity_pct": float(humidity_int),
        }
