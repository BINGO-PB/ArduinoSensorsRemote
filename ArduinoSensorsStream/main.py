"""Main application – runs on the host computer.

Connects to the Raspberry Pi payload server, receives sensor readings,
and updates Prometheus metrics.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from ArduinoSensorsStream.config.settings import load_settings
from ArduinoSensorsStream.metrics.prometheus import MetricsServer
from ArduinoSensorsStream.streaming.tcp_stream import TCPReceiver

logger = logging.getLogger(__name__)


class SensorStreamApp:
    """Host-side application that receives and processes sensor data.

    Args:
        config_path: Path to settings.toml (or *None* for auto-discovery).
    """

    def __init__(self, config_path: str | None = None) -> None:
        self._config = load_settings(config_path)
        self._metrics = MetricsServer(self._config["metrics"])
        self._receiver: TCPReceiver | None = None

    def start(self) -> None:
        """Start the metrics server and begin receiving sensor data."""
        self._metrics.start()
        self._metrics.set_up(True)
        self._init_receiver()
        if self._receiver:
            self._receiver.start()
        logger.info("SensorStreamApp running. Press Ctrl-C to stop.")

    def stop(self) -> None:
        """Stop all components."""
        self._metrics.set_up(False)
        if self._receiver:
            self._receiver.stop()
        self._metrics.stop()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _init_receiver(self) -> None:
        streaming_cfg = self._config.get("streaming", {})
        address = streaming_cfg.get("address", "tcp://localhost:5556")
        self._receiver = TCPReceiver(address=address, callback=self._handle_message)

    def _handle_message(self, message: str) -> None:
        try:
            reading: dict[str, Any] = json.loads(message)
            self._metrics.record_reading(reading)
            logger.debug("Received reading: %s", reading)
        except json.JSONDecodeError as exc:
            logger.warning("Invalid JSON message received: %s (%s)", message, exc)
   
    def _handle_message(self, message: str) -> None:
        try:
            reading: dict[str, Any] = json.loads(message)
            self._metrics.record_reading(reading)
            logger.debug("Received reading: %s", reading)
        except json.JSONDecodeError as exc:
            logger.warning("Invalid JSON message received: %s (%s)", message, exc)
        except Exception:
            logger.exception("Error processing message: %r", message)