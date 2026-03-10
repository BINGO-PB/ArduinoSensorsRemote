"""Payload server – runs on the Raspberry Pi.

Reads sensor data from an Arduino via pyfirmata2 and streams readings
to the main computer using ZMQ or TCP.

Usage::

    python3 server.py --config /path/to/settings.toml
"""

from __future__ import annotations

import argparse
import json
import logging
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
from ArduinoSensorsStream.streaming.zmq_stream import ZMQPublisher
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
        self._publisher: Any = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Connect to Arduino, initialise sensors, and start streaming."""
        arduino_cfg = self._config["arduino"]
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

    def stop(self) -> None:
        """Stop the streaming loop."""
        self._running = False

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
            logger.info("INA3221 sensor initialised at I2C addr 0x%02X.",
                        cfg.get("i2c_address", 0x40))

    def _init_publisher(self) -> None:
        streaming_cfg = self._config.get("streaming", {})
        protocol = streaming_cfg.get("protocol", "zmq")
        address = streaming_cfg.get("address", "tcp://0.0.0.0:5555")
        topic = streaming_cfg.get("topic", "sensors")

        if protocol == "zmq":
            self._publisher = ZMQPublisher(address=address, topic=topic)
        else:
            self._publisher = TCPPublisher(address=address)
        self._publisher.start()
        logger.info("Publisher started (%s) on %s.", protocol, address)

    def _loop(self) -> None:
        logger.info("Streaming sensor data … (Ctrl-C to stop)")
        while self._running:
            for sensor in self._sensors:
                reading = sensor.read()
                reading["timestamp"] = time.time()
                payload = json.dumps(reading)
                self._publisher.publish(payload)
                logger.debug("Published: %s", payload)
            # Use the minimum interval across active sensors
            intervals = [getattr(s, "interval", 1.0) for s in self._sensors]
            time.sleep(min(intervals) if intervals else 1.0)

        if self._publisher:
            self._publisher.stop()
        if self._board:
            self._board.exit()
        logger.info("Payload server stopped.")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ArduinoSensorsStream payload server (runs on Raspberry Pi)."
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to settings.toml (default: auto-discover).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    config = load_settings(args.config)
    server = PayloadServer(config)

    def _handle_signal(sig: int, frame: Any) -> None:
        logger.info("Received signal %d, shutting down …", sig)
        server.stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    server.start()


if __name__ == "__main__":
    main()
