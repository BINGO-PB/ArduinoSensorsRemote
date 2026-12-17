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
from ArduinoSensorsStream.storage.aggregation import WindowAggregator
from ArduinoSensorsStream.storage.postgres import PostgresStorage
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
        database_config = self._config.get("database", {})
        self._storage = (
            PostgresStorage(database_config)
            if database_config.get("enabled", False)
            else None
        )
        self._aggregator: WindowAggregator | None = None
        if self._storage:
            window_s = int(database_config.get("aggregate_window_s", 0) or 0)
            if window_s > 0:
                self._aggregator = WindowAggregator(
                    window_s,
                    self._storage.record_aggregate,
                    min_samples=int(
                        database_config.get("aggregate_min_samples", 1) or 0
                    ),
                )
        self._receiver: TCPReceiver | None = None

    def start(self) -> None:
        """Start storage and metrics services, then receive sensor data."""
        if self._storage:
            self._storage.start()
            if self._aggregator:
                logger.info(
                    "Banco: gravando medias por janela; leituras cruas %s.",
                    "habilitadas" if self._storage.store_raw else "desabilitadas",
                )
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
        if self._aggregator:
            try:
                # Fecha a janela em andamento antes de derrubar a conexao.
                self._aggregator.flush()
            except Exception:
                logger.exception("Falha ao gravar a janela parcial no encerramento")
        if self._storage:
            self._storage.stop()
        self._metrics.stop()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _init_receiver(self) -> None:
        streaming_cfg = self._config.get("streaming", {})
        # ``address`` is the Raspberry Pi's bind address (usually 0.0.0.0);
        # the host needs a separate, routable address for its TCP connection.
        address = streaming_cfg.get(
            "receiver_address",
            streaming_cfg.get("address", "tcp://localhost:5556"),
        )
        # O Pi publica heartbeat periodico; silencio bem acima disso indica
        # conexao morta (sem FIN) e dispara a reconexao.
        heartbeat_s = float(streaming_cfg.get("heartbeat_interval_s", 0.0) or 0.0)
        idle_timeout_s = max(10.0 * heartbeat_s, 30.0) if heartbeat_s > 0 else None
        self._receiver = TCPReceiver(
            address=address,
            callback=self._handle_message,
            idle_timeout_s=idle_timeout_s,
        )

    def _handle_message(self, message: str) -> None:
        try:
            reading: dict[str, Any] = json.loads(message)
            if reading.get("type") == "heartbeat":
                # Sinal de vida do Pi: nao e amostra e nao deve contar metrica.
                logger.debug("Heartbeat recebido: %s", reading)
                return
            self._metrics.record_reading(reading)
            if self._aggregator:
                self._aggregator.add(reading)
            if self._storage and self._storage.store_raw:
                self._storage.record_reading(reading)
            logger.debug("Received reading: %s", reading)
        except json.JSONDecodeError as exc:
            logger.warning("Invalid JSON message received: %s (%s)", message, exc)
        except Exception:
            logger.exception("Error processing message: %r", message)