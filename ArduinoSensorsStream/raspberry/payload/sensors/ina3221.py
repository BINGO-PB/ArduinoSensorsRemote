"""INA3221 triple-channel current/voltage sensor reader using Raspberry Pi I2C (smbus2).

Why:
- pyfirmata2.Arduino used in this project doesn't expose I2C methods (no i2c_config/i2c_read),
  so reading INA3221 through Firmata is not possible with the current stack.
- INA3221 is natively an I2C sensor and is best read directly on the Raspberry Pi.

Requirements on Raspberry Pi:
- Enable I2C (raspi-config -> Interface Options -> I2C)
- Install: pip3 install smbus2
"""

from __future__ import annotations

import logging
import struct
from typing import Any

logger = logging.getLogger(__name__)

try:
    from smbus2 import SMBus
except ModuleNotFoundError:
    SMBus = None  # type: ignore[assignment]


# INA3221 register addresses
_REG_CONFIG = 0x00
_REG_SHUNT_VOLTAGE = {1: 0x01, 2: 0x03, 3: 0x05}
_REG_BUS_VOLTAGE = {1: 0x02, 2: 0x04, 3: 0x06}

# LSB values
_SHUNT_LSB_V = 40e-6  # 40 µV per LSB
_BUS_LSB_V = 8e-3     # 8 mV per LSB


class INA3221Reader:
    """Read voltage, current, and power from an INA3221 sensor via Raspberry Pi I2C.

    Args:
        board: Kept for compatibility with the rest of the codebase (not used here).
        config: The ``[sensors.ina3221]`` configuration section.

    Supported config keys:
        i2c_address: int (default: 0x40)
        i2c_bus: int (default: 1)
        channels: list[int] (default: [1,2,3])
        shunt_resistance: list[float] (default: [0.1,0.1,0.1]) per channel
        interval: float (default: 1.0)
    """

    SENSOR_MODEL = "INA3221"

    def __init__(self, board: Any, config: dict[str, Any]) -> None:
        if SMBus is None:
            raise ModuleNotFoundError(
                "Missing dependency 'smbus2'. Install on Raspberry Pi: pip3 install smbus2"
            )

        self._board = board  # not used, but kept for compatibility
        self._address: int = int(config.get("i2c_address", 0x40))
        self._i2c_bus: int = int(config.get("i2c_bus", 1))

        self._channels: list[int] = list(config.get("channels", [1, 2, 3]))
        shunt_list = config.get("shunt_resistance", [0.1, 0.1, 0.1])
        self._shunt: dict[int, float] = {
            ch: float(shunt_list[i]) if i < len(shunt_list) else 0.1
            for i, ch in enumerate(self._channels)
        }

        self.interval: float = float(config.get("interval", 1.0))

        # Open bus once and reuse
        self._bus = SMBus(self._i2c_bus)

        logger.info(
            "INA3221 initialised on Raspberry I2C bus %d, addr 0x%02X, channels=%s",
            self._i2c_bus,
            self._address,
            self._channels,
        )

    def close(self) -> None:
        try:
            self._bus.close()
        except Exception:
            logger.debug("Ignoring INA3221 I2C close error", exc_info=True)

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
            except Exception as exc:  # hardware-dependent
                logger.warning(
                    "INA3221 read error on channel %d (addr 0x%02X): %s",
                    ch,
                    self._address,
                    exc,
                )
                result[f"channel_{ch}"] = None
        return result

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_register(self, register: int) -> int:
        """Read a 16-bit big-endian register from the INA3221 over I2C."""
        # INA registers are big-endian; SMBus read_word_data returns little-endian on many platforms.
        raw = self._bus.read_word_data(self._address, register)
        be = struct.unpack(">H", struct.pack("<H", raw))[0]
        return be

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