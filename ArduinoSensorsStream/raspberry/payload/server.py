"""Payload server – runs on the Raspberry Pi.

Reads sensor data from an Arduino via pyfirmata2 and streams readings
to the main computer using TCP.

Usage::

    python3 server.py --config /path/to/settings.toml
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Allow running the server as a standalone script deployed on the Pi by
# adding its parent directories to sys.path when necessary.
# ---------------------------------------------------------------------------
_HERE = Path(__file__).parent
sys.path.insert(0, str(_HERE.parent.parent.parent))

try:
    import pyfirmata2
except ImportError:
    pyfirmata2 = None  # type: ignore[assignment]

from ArduinoSensorsStream.config.settings import load_settings
from ArduinoSensorsStream.raspberry.payload.sensors.dht11 import DHT11Reader
from ArduinoSensorsStream.raspberry.payload.sensors.ina3221 import INA3221Reader
from ArduinoSensorsStream.streaming.tcp_stream import TCPPublisher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


class PayloadServer:
    """Initialises sensors and streams readings to the remote server.

    Args:
        config: Full parsed configuration dictionary from settings.toml.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._running = False
        self._board: Any = None
        self._sensors: list[Any] = []
        self._publisher: TCPPublisher | None = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Connect to Arduino, initialise sensors, and start streaming."""
        try:
            arduino_cfg = self._config.get("arduino", {})
            port = arduino_cfg.get("port", "/dev/ttyUSB0")
            baud = int(arduino_cfg.get("baud_rate", 57600))

            if pyfirmata2 is None:
                raise RuntimeError(
                    "pyfirmata2 is not installed. "
                    "Install it with: pip install pyfirmata2"
                )

            logger.info("Connecting to Arduino on %s at %d baud …", port, baud)
            self._board = pyfirmata2.Arduino(port, baudrate=baud)

            # Start the iterator thread so pin.read() returns up-to-date values
            it = pyfirmata2.util.Iterator(self._board)
            it.start()
            logger.info("Arduino connected.")

            self._init_sensors()
            self._init_publisher()

            self._running = True
            self._loop()
        finally:
            self._cleanup()

    def stop(self) -> None:
        """Stop the streaming loop."""
        self._running = False

    def _cleanup(self) -> None:
        """Cleanup publisher + board (safe to call multiple times)."""
        try:
            if self._publisher is not None:
                self._publisher.stop()
        except Exception as exc:
            logger.warning("Error stopping publisher: %s", exc)
        finally:
            self._publisher = None

        try:
            if self._board is not None:
                self._board.exit()
        except Exception as exc:
            logger.warning("Error closing board: %s", exc)
        finally:
            self._board = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _init_sensors(self) -> None:
        sensors_cfg = self._config.get("sensors", {})
        active = sensors_cfg.get("active", [])

        if "dht11" in active:
            cfg = sensors_cfg.get("dht11", {})
            self._sensors.append(DHT11Reader(self._board, cfg))
            logger.info("DHT11 sensor initialised on pin %s.", cfg.get("pin", 4))

        if "ina3221" in active:
            cfg = sensors_cfg.get("ina3221", {})
            self._sensors.append(INA3221Reader(self._board, cfg))
            logger.info(
                "INA3221 sensor initialised at I2C addr 0x%02X.",
                cfg.get("i2c_address", 0x40),
            )

    def _init_publisher(self) -> None:
        streaming_cfg = self._config.get("streaming", {})
        address = streaming_cfg.get("address", "tcp://0.0.0.0:5556")

        self._publisher = TCPPublisher(address=address)
        self._publisher.start()
        logger.info("Publisher started (tcp) on %s.", address)

    def _loop(self) -> None:
        logger.info("Streaming sensor data … (Ctrl-C to stop)")
        assert self._publisher is not None

        while self._running:
            for sensor in self._sensors:
                if not self._running:
                    break
                try:
                    reading = sensor.read()
                    if not isinstance(reading, dict):
                        logger.warning("Ignoring non-dict reading from %s: %r", sensor, reading)
                        continue

                    reading["timestamp"] = time.time()
                    payload = json.dumps(reading, ensure_ascii=False)
                    self._publisher.publish(payload)
                    logger.debug("Published: %s", payload)
                except Exception as exc:
                    logger.warning("Sensor/publish error: %s", exc)

            # Use the minimum interval across active sensors
            intervals = [float(getattr(s, "interval", 1.0)) for s in self._sensors]
            sleep_s = min(intervals) if intervals else 1.0

            # Sleep in short chunks so stop() takes effect quickly
            end = time.monotonic() + sleep_s
            while self._running and time.monotonic() < end:
                time.sleep(0.1)

        logger.info("Payload server stopped.")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ArduinoSensorsStream payload server (runs on Raspberry Pi)."
    )
    parser.add_argument(
        "--config",
        required=True,
        help="Path to settings.toml.",
    )
    parser.add_argument(
        "--pid-file",
        default=None,
        help="Path to PID file (optional).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    config = load_settings(args.config)
    server = PayloadServer(config)

    pid_path = args.pid_file
    if pid_path:
        Path(pid_path).write_text(str(os.getpid()))
        logger.info("Wrote PID file to %s", pid_path)

    def _handle_signal(sig: int, frame: Any) -> None:
        logger.info("Received signal %d, shutting down …", sig)
        server.stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        server.start()
    finally:
        if pid_path:
            try:
                Path(pid_path).unlink(missing_ok=True)
                logger.info("Removed PID file %s", pid_path)
            except Exception as exc:
                logger.warning("Failed to remove PID file %s: %s", pid_path, exc)

if __name__ == "__main__":
    main()