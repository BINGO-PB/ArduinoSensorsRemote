"""INA3221 triple-channel current/voltage sensor reader using pyfirmata2 I2C."""

from __future__ import annotations

import logging
import struct
from typing import Any

logger = logging.getLogger(__name__)

# INA3221 register addresses
_REG_CONFIG = 0x00
_REG_SHUNT_VOLTAGE = {1: 0x01, 2: 0x03, 3: 0x05}
_REG_BUS_VOLTAGE = {1: 0x02, 2: 0x04, 3: 0x06}

# LSB values
_SHUNT_LSB_V = 40e-6   # 40 µV per LSB
_BUS_LSB_V = 8e-3      # 8 mV per LSB


class INA3221Reader:
    """Read voltage, current, and power from an INA3221 sensor via pyfirmata2 I2C.

    Args:
        board: An initialised ``pyfirmata2.Arduino`` board instance.
        config: The ``[sensors.ina3221]`` configuration section.
    """

    SENSOR_MODEL = "INA3221"

    def __init__(self, board: Any, config: dict[str, Any]) -> None:
        self._board = board
        self._address: int = int(config.get("i2c_address", 0x40))
        self._channels: list[int] = list(config.get("channels", [1, 2, 3]))
        shunt_list = config.get("shunt_resistance", [0.1, 0.1, 0.1])
        self._shunt: dict[int, float] = {
            ch: float(shunt_list[i]) if i < len(shunt_list) else 0.1
            for i, ch in enumerate(self._channels)
        }
        self.interval: float = float(config.get("interval", 1.0))
        # Configure I2C on the board
        self._board.i2c_config()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def read(self) -> dict[str, Any]:
        """Read all configured channels.

        Returns:
            Dictionary with per-channel measurements and a ``"sensor"`` key.
        """
        result: dict[str, Any] = {"sensor": self.SENSOR_MODEL, "address": self._address}
        for ch in self._channels:
            try:
                shunt_v = self._read_shunt_voltage(ch)
                bus_v = self._read_bus_voltage(ch)
                current_a = shunt_v / self._shunt[ch] if self._shunt[ch] else None
                power_w = (bus_v * current_a) if current_a is not None else None
                result[f"channel_{ch}"] = {
                    "bus_voltage_v": bus_v,
                    "shunt_voltage_v": shunt_v,
                    "current_a": current_a,
                    "power_w": power_w,
                }
            except Exception as exc:  # pragma: no cover – hardware-dependent
                logger.warning(
                    "INA3221 read error on channel %d (addr 0x%02X): %s",
                    ch, self._address, exc,
                )
                result[f"channel_{ch}"] = None
        return result

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_register(self, register: int) -> int:
        """Read a 16-bit big-endian register from the INA3221 over I2C."""
        self._board.i2c_read(self._address, register, 2)
        raw = self._board.i2c_read_request(self._address, register, 2)
        if raw is None or len(raw) < 2:
            raise IOError(
                f"I2C read failed for address 0x{self._address:02X} reg 0x{register:02X}"
            )
        return struct.unpack(">H", bytes(raw[:2]))[0]

    def _read_shunt_voltage(self, channel: int) -> float:
        raw = self._read_register(_REG_SHUNT_VOLTAGE[channel])
        # Sign-extend 13-bit two's complement value (bits 15:3)
        value = raw >> 3
        if value & 0x1000:
            value -= 0x2000
        return value * _SHUNT_LSB_V

    def _read_bus_voltage(self, channel: int) -> float:
        raw = self._read_register(_REG_BUS_VOLTAGE[channel])
        value = (raw >> 3) & 0x1FFF
        return value * _BUS_LSB_V
