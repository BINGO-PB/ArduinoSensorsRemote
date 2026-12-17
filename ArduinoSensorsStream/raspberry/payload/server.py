"""Payload server – runs on the Raspberry Pi.

Reads sensor data from an Arduino via Serial JSON and streams readings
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
import threading
import time
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Allow running the server as a standalone script deployed on the Pi by
# adding its parent directories to sys.path when necessary.
# ---------------------------------------------------------------------------
_HERE = Path(__file__).parent
sys.path.insert(0, str(_HERE.parent.parent.parent))

from ArduinoSensorsStream.config.settings import load_settings
from ArduinoSensorsStream.raspberry.payload.health import raspberry_health
from ArduinoSensorsStream.raspberry.payload.local_recorder import LocalRecorder
from ArduinoSensorsStream.raspberry.payload.sensors.serial_json import SerialJSONReader
from ArduinoSensorsStream.streaming.tcp_stream import TCPPublisher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def _sensor_failure_hints(sensor_name: str) -> list[str]:
    """Return actionable hints for common sensor failures."""
    if sensor_name.upper() == "INA3221":
        return [
            "I2C desabilitado no Raspberry (habilite via `sudo raspi-config` -> Interface Options -> I2C).",
            "Endereço I2C incorreto (verifique com `i2cdetect -y 1` e ajuste `i2c_address`).",
            "Barramento incorreto (ajuste `i2c_bus`, normalmente é 1).",
            "Biblioteca faltando: instale `pip3 install smbus2`.",
            "Fiação: SDA/SCL invertidos, sem GND comum, ou sensor sem alimentação.",
        ]
    if sensor_name.upper() == "DHT11":
        return [
            "GPIO/pino incorreto no settings.toml.",
            "Sem pull-up (dependendo do módulo), ou fiação incorreta.",
            "Permissão/ambiente: driver GPIO ausente (ex.: RPi.GPIO/gpiozero, dependendo da implementação do seu DHT11Reader).",
        ]
    return []


def _log_sensor_disabled(sensor_name: str, exc: Exception) -> None:
    hints = _sensor_failure_hints(sensor_name)
    hint_text = ("\n- " + "\n- ".join(hints)) if hints else ""
    logger.warning(
        "%s DISABLED due to error: %s: %s%s",
        sensor_name,
        type(exc).__name__,
        exc,
        ("\nPossible causes / how to fix:" + hint_text) if hint_text else "",
        exc_info=True,
    )


def _sensor_name(sensor: Any) -> str:
    return str(getattr(sensor, "SENSOR_MODEL", sensor.__class__.__name__))


def _record_timestamp(reading: dict[str, Any], received_at: float) -> float:
    """Instante que representa o registro.

    Janelas agregadas cobrem ``[recebido - window_seconds, recebido]``; associar
    a media ao fim da janela deslocaria a serie em meia janela (15 min numa
    janela de 30 min). Por isso a janela usa o centro.
    """
    window_s = reading.get("window_seconds")
    if isinstance(window_s, (int, float)) and window_s > 0:
        return received_at - float(window_s) / 2.0
    return received_at


class PayloadServer:
    """Initialises sensors and streams readings to the remote server."""

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._running = False
        self._board: Any = None  # kept for backward compat, unused in serial_json mode
        self._sensors: list[Any] = []
        self._publisher: TCPPublisher | None = None
        # Gravacao de seguranca no pendrive do Pi: se o host cair, a serie
        # continua existindo aqui (ver tools/merge_days.py).
        self._recorder = LocalRecorder(config.get("recording", {}))

        self._drop_failed_sensors: bool = bool(
            config.get("sensors", {}).get("drop_failed_sensors", True)
        )

        streaming_cfg = config.get("streaming", {})
        # Sinal de vida independente da aquisicao: permite ao host distinguir
        # "Pi morto" de "Pi vivo sem leituras" em segundos, em vez de meia hora.
        self._heartbeat_interval_s = float(streaming_cfg.get("heartbeat_interval_s", 3.0) or 0.0)
        # Sem leitura nova por mais que isso, o heartbeat marca
        # acquisition.status = "stalled". Com amostragem de 1 s, 20 s = 20
        # leituras perdidas.
        self._stall_after_s = float(streaming_cfg.get("stall_after_s", 20.0) or 0.0)
        self._last_reading_at: float | None = None
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

        campaign_cfg = config.get("campaign", {})
        duration_hours = float(campaign_cfg.get("duration_hours", 0.0) or 0.0)
        self._duration_s: float | None = (
            duration_hours * 3600.0 if duration_hours > 0 else None
        )
        self._deadline: float | None = None

    def start(self) -> None:
        """Initialise sensors and start streaming."""
        try:
            # O publicador sobe primeiro: a porta TCP fica aberta logo, e uma
            # porta ocupada falha antes de abrir (e resetar) a serial.
            self._init_publisher()
            self._init_sensors()
            self._recorder.start()

            self._running = True
            self._start_heartbeat()
            self._loop()
        finally:
            self._cleanup()

    def stop(self) -> None:
        self._running = False
        # Chamado do handler de sinal: libera o laco preso em readline().
        for sensor in list(self._sensors):
            interrupt = getattr(sensor, "interrupt", None)
            if callable(interrupt):
                interrupt()

    # -- heartbeat ---------------------------------------------------------
    def _start_heartbeat(self) -> None:
        if self._heartbeat_interval_s <= 0:
            logger.info("Heartbeat desabilitado (heartbeat_interval_s = 0).")
            return
        self._heartbeat_stop.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name="heartbeat", daemon=True
        )
        self._heartbeat_thread.start()
        logger.info("Heartbeat TCP a cada %.1f s.", self._heartbeat_interval_s)

    def _stop_heartbeat(self) -> None:
        self._heartbeat_stop.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=2.0)
            self._heartbeat_thread = None

    def _heartbeat_loop(self) -> None:
        # Thread separada de proposito: o laco de aquisicao pode ficar preso
        # na leitura serial (timeout de dezenas de segundos) e o host ainda
        # precisa saber que o Pi esta vivo.
        while not self._heartbeat_stop.wait(self._heartbeat_interval_s):
            if not self._running:
                return
            try:
                self._emit_heartbeat()
            except Exception:
                logger.debug("Falha ao publicar heartbeat", exc_info=True)

    def _emit_heartbeat(self) -> None:
        """Publica sinal de vida. Nao grava: heartbeat nao e amostra."""
        publisher = self._publisher
        if publisher is None:
            return

        age = (
            None
            if self._last_reading_at is None
            else round(time.monotonic() - self._last_reading_at, 1)
        )
        sensor = self._sensors[0] if self._sensors else None
        snapshot = getattr(sensor, "health_snapshot", None)
        record = {
            "type": "heartbeat",
            "sensor": "HEARTBEAT",
            "timestamp": time.time(),
            "acquisition": {
                "status": (
                    "unknown" if age is None
                    else "ok" if not self._stall_after_s or age <= self._stall_after_s
                    else "stalled"
                ),
                "last_reading_age_s": age,
            },
            "health": {
                "arduino": {
                    "serial": (
                        snapshot() if callable(snapshot) else {"status": "unavailable"}
                    )
                },
                "raspberry": {
                    "tcp_publisher": publisher.health_snapshot(),
                    "recording": self._recorder.health_snapshot(),
                },
            },
        }
        self._publish(json.dumps(record, ensure_ascii=False))

    def _campaign_expired(self) -> bool:
        return self._deadline is not None and time.monotonic() >= self._deadline

    def _emit(self, record: dict[str, Any]) -> None:
        """Grava e publica uma leitura pronta."""
        payload = json.dumps(record, ensure_ascii=False)
        # Rede de seguranca primeiro: a gravacao local nao pode depender da
        # rede nem de um consumidor que parou de ler.
        self._recorder.write(payload)
        self._last_reading_at = time.monotonic()
        # O relogio da campanha comeca na primeira leitura valida, nao no
        # boot: assim as 2 h correspondem a dados efetivamente medidos.
        if self._duration_s is not None and self._deadline is None:
            self._deadline = self._last_reading_at + self._duration_s
            logger.info(
                "Campanha limitada a %.1f h (a partir da primeira leitura).",
                self._duration_s / 3600.0,
            )
        self._publish(payload)

    def _publish(self, payload: str) -> None:
        publisher = self._publisher
        if publisher is None:
            return
        try:
            publisher.publish(payload)
        except Exception as exc:
            logger.warning("Falha ao publicar: %s", exc)

    def _cleanup(self) -> None:
        try:
            self._stop_heartbeat()
        except Exception as exc:
            logger.warning("Error stopping heartbeat: %s", exc)

        try:
            self._recorder.stop()
        except Exception as exc:
            logger.warning("Error stopping local recorder: %s", exc)

        try:
            if self._publisher is not None:
                self._publisher.stop()
        except Exception as exc:
            logger.warning("Error stopping publisher: %s", exc)
        finally:
            self._publisher = None

        for s in list(self._sensors):
            try:
                close_fn = getattr(s, "close", None)
                if callable(close_fn):
                    close_fn()
            except Exception:
                logger.debug("Ignoring sensor close error for %s", _sensor_name(s), exc_info=True)
        self._sensors.clear()

        # No pyfirmata2 board in serial_json mode, but keep safe cleanup
        try:
            if self._board is not None:
                self._board.exit()
        except Exception as exc:
            logger.warning("Error closing board: %s", exc)
        finally:
            self._board = None

    def _init_sensors(self) -> None:
        sensors_cfg = self._config.get("sensors", {})
        active = sensors_cfg.get("active", [])

        self._sensors = []

        if "serial_json" in active:
            try:
                cfg = sensors_cfg.get("serial_json", {})
                self._sensors.append(SerialJSONReader(cfg))
                logger.info("SerialJSONReader enabled.")
            except Exception as exc:
                _log_sensor_disabled("serial_json", exc)

        if not self._sensors:
            logger.warning("No sensors enabled/available. Check [sensors].active.")

    def _init_publisher(self) -> None:
        streaming_cfg = self._config.get("streaming", {})
        address = streaming_cfg.get("address", "tcp://0.0.0.0:5556")

        self._publisher = TCPPublisher(address=address)
        self._publisher.start()
        logger.info("Publisher started (tcp) on %s.", address)

    def _loop(self) -> None:
        logger.info("Streaming imediato: cada leitura recebida sera publicada e gravada.")

        if self._recorder.enabled:
            logger.info("Gravacao local de seguranca ativa em %s.", self._recorder.base)
        else:
            logger.warning(
                "Gravacao local de seguranca INATIVA: apenas o host armazenara dados. "
                "Verifique [recording] no settings.toml."
            )
        assert self._publisher is not None

        if self._duration_s is None:
            logger.info("Campanha sem limite de duracao ([campaign].duration_hours = 0).")
        else:
            logger.info(
                "Campanha de %.1f h; o relogio comeca na primeira leitura.",
                self._duration_s / 3600.0,
            )

        last_error_log: dict[str, float] = {}

        while self._running and not self._campaign_expired():
            for sensor in list(self._sensors):
                if not self._running:
                    break

                sensor_model = _sensor_name(sensor)

                try:
                    reading = sensor.read()
                    if not isinstance(reading, dict):
                        logger.warning(
                            "Ignoring non-dict reading from %s: %r", sensor_model, reading
                        )
                        continue

                    # Linhas de boot/erro do sketch sao diagnostico, nao amostra:
                    # nao entram no dataset nem resetam a idade da ultima leitura.
                    if reading.get("status") in {"boot", "error"}:
                        logger.info("Status do Arduino: %s", reading)
                        continue

                    received_at = time.time()
                    reading["timestamp"] = _record_timestamp(reading, received_at)
                    serial_health = getattr(sensor, "health_snapshot", None)
                    publisher_health = self._publisher.health_snapshot()
                    recording_health = self._recorder.health_snapshot()
                    firmware_health = reading.get("health")
                    if isinstance(firmware_health, dict):
                        arduino_health = dict(firmware_health)
                    else:
                        arduino_health = {"status": "unavailable"}
                    arduino_health["sample_sequence"] = reading.get("sample_sequence")
                    arduino_health["uptime_ms"] = reading.get("uptime_ms")
                    arduino_health["serial"] = (
                        serial_health()
                        if callable(serial_health)
                        else {"status": "unavailable"}
                    )
                    if (
                        arduino_health["status"] == "ok"
                        and arduino_health["serial"]["status"] in {"warning", "degraded"}
                    ):
                        arduino_health["status"] = "warning"
                    reading["health"] = {
                        "raspberry": raspberry_health(
                            self._recorder.base,
                            arduino_health["serial"],
                            publisher_health,
                            recording_health,
                        ),
                        "arduino": arduino_health,
                    }
                    self._emit(reading)
                    logger.debug("Read (%s): %s", sensor_model, reading)

                except TimeoutError:
                    # Com o Arduino publicando a cada 1 s, um timeout isolado
                    # ainda pode ser ruido; o heartbeat e o health da serial
                    # reportam o silencio real. Nao conta como falha nem
                    # descarta o sensor.
                    continue
                except Exception as exc:
                    # A falha se repete a cada leitura; registra no maximo uma
                    # vez por minuto por sensor para nao inundar o log.
                    now = time.monotonic()
                    if now - last_error_log.get(sensor_model, 0.0) >= 60.0:
                        _log_sensor_disabled(sensor_model, exc)
                        last_error_log[sensor_model] = now

                    if self._drop_failed_sensors and sensor in self._sensors:
                        logger.warning(
                            "Dropping sensor %s after runtime failure to avoid repeated errors. "
                            "Set [sensors].drop_failed_sensors=false to keep retrying.",
                            sensor_model,
                        )
                        self._sensors.remove(sensor)

            intervals = [float(getattr(s, "interval", 1.0)) for s in self._sensors]
            sleep_s = min(intervals) if intervals else 1.0

            end = time.monotonic() + sleep_s
            while (
                self._running
                and time.monotonic() < end
                and not self._campaign_expired()
            ):
                time.sleep(0.1)

        if self._campaign_expired():
            self._running = False
            logger.info("Duracao da campanha atingida; encerrando.")

        logger.info("Payload server stopped.")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ArduinoSensorsStream payload server (runs on Raspberry Pi)."
    )
    parser.add_argument("--config", required=True, help="Path to settings.toml.")
    parser.add_argument("--pid-file", default=None, help="Path to PID file (optional).")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    config = load_settings(args.config)
    server = PayloadServer(config)

    pid_path = args.pid_file
    if pid_path:
        Path(pid_path).write_text(str(os.getpid()) + "\n", encoding="utf-8")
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