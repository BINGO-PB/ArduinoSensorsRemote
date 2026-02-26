"""Prometheus metrics server for health-check and monitoring."""

from __future__ import annotations

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

logger = logging.getLogger(__name__)


class MetricsServer:
    """Embedded HTTP server that exposes Prometheus metrics.

    Metrics exposed:
    - ``arduino_sensors_readings_total`` – total sensor readings published.
    - ``arduino_sensors_temperature_celsius`` – latest DHT11 temperature.
    - ``arduino_sensors_humidity_percent`` – latest DHT11 humidity.
    - ``arduino_sensors_bus_voltage_volts`` – latest INA3221 bus voltage per channel.
    - ``arduino_sensors_current_amperes`` – latest INA3221 current per channel.
    - ``arduino_sensors_up`` – 1 when the streaming service is running, 0 otherwise.

    Args:
        config: The ``[metrics]`` section of the settings.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self._port: int = int(config.get("port", 9090))
        self._path: str = config.get("path", "/metrics")
        self._healthcheck: bool = bool(config.get("healthcheck", True))
        self._registry = CollectorRegistry()
        self._server: HTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._setup_metrics()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Start the HTTP server in a background thread."""
        handler = self._make_handler()
        self._server = HTTPServer(("", self._port), handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        logger.info(
            "Prometheus metrics server started on port %d (path=%s)",
            self._port, self._path,
        )

    def stop(self) -> None:
        """Shutdown the HTTP server."""
        if self._server:
            self._server.shutdown()
            self._server = None
        if self._thread:
            self._thread.join(timeout=2)
        logger.info("Prometheus metrics server stopped.")

    def record_reading(self, reading: dict[str, Any]) -> None:
        """Update metrics from a sensor reading dictionary.

        Args:
            reading: Parsed JSON sensor reading as returned by a sensor reader.
        """
        sensor = reading.get("sensor", "unknown")
        self._readings_total.labels(sensor=sensor).inc()

        if sensor == "DHT11":
            temp = reading.get("temperature_c")
            hum = reading.get("humidity_pct")
            if temp is not None:
                self._temperature.labels(sensor=sensor).set(temp)
            if hum is not None:
                self._humidity.labels(sensor=sensor).set(hum)

        elif sensor == "INA3221":
            for ch in (1, 2, 3):
                ch_data = reading.get(f"channel_{ch}")
                if not ch_data:
                    continue
                bus_v = ch_data.get("bus_voltage_v")
                current = ch_data.get("current_a")
                if bus_v is not None:
                    self._bus_voltage.labels(sensor=sensor, channel=str(ch)).set(bus_v)
                if current is not None:
                    self._current.labels(sensor=sensor, channel=str(ch)).set(current)

    def set_up(self, value: bool) -> None:
        """Set the ``arduino_sensors_up`` gauge.

        Args:
            value: ``True`` = service is running, ``False`` = service is down.
        """
        self._up.set(1 if value else 0)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _setup_metrics(self) -> None:
        self._readings_total = Counter(
            "arduino_sensors_readings_total",
            "Total number of sensor readings published.",
            ["sensor"],
            registry=self._registry,
        )
        self._temperature = Gauge(
            "arduino_sensors_temperature_celsius",
            "Latest temperature reading from DHT11 in Celsius.",
            ["sensor"],
            registry=self._registry,
        )
        self._humidity = Gauge(
            "arduino_sensors_humidity_percent",
            "Latest relative humidity reading from DHT11 in percent.",
            ["sensor"],
            registry=self._registry,
        )
        self._bus_voltage = Gauge(
            "arduino_sensors_bus_voltage_volts",
            "Latest INA3221 bus voltage in Volts.",
            ["sensor", "channel"],
            registry=self._registry,
        )
        self._current = Gauge(
            "arduino_sensors_current_amperes",
            "Latest INA3221 current in Amperes.",
            ["sensor", "channel"],
            registry=self._registry,
        )
        self._up = Gauge(
            "arduino_sensors_up",
            "1 if the Arduino sensor streaming service is running, 0 otherwise.",
            registry=self._registry,
        )

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        registry = self._registry
        metrics_path = self._path
        healthcheck = self._healthcheck

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                if self.path == metrics_path:
                    output = generate_latest(registry)
                    self.send_response(200)
                    self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                    self.end_headers()
                    self.wfile.write(output)
                elif healthcheck and self.path in ("/health", "/healthz"):
                    body = json.dumps({"status": "ok"}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, fmt: str, *args: Any) -> None:  # noqa: D401
                logger.debug(fmt, *args)

        return _Handler
