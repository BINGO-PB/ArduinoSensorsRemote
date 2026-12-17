"""Tests for Prometheus MetricsServer."""

from __future__ import annotations

import json
import time
import urllib.request

import pytest

from ArduinoSensorsStream.metrics.prometheus import MetricsServer


@pytest.fixture
def metrics_server():
    cfg = {"port": 19090, "path": "/metrics", "healthcheck": True}
    server = MetricsServer(cfg)
    server.start()
    time.sleep(0.1)
    yield server
    server.stop()


def metric_value(body: str, name: str, **labels: str) -> float:
    """Devolve o valor de uma metrica, independente da ordem dos rotulos."""
    for line in body.splitlines():
        if line.startswith("#") or not line.startswith(name):
            continue
        head, _, value = line.rpartition(" ")
        if all(f'{key}="{val}"' in head for key, val in labels.items()):
            return float(value)
    raise AssertionError(f"Metrica nao encontrada: {name} {labels}")


class TestMetricsServer:
    def test_metrics_endpoint(self, metrics_server):
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            assert resp.status == 200
            body = resp.read().decode()
        assert "arduino_sensors_up" in body

    def test_healthcheck_endpoint(self, metrics_server):
        with urllib.request.urlopen("http://localhost:19090/health") as resp:
            assert resp.status == 200
            data = json.loads(resp.read())
        assert data["status"] == "ok"

    def test_healthz_endpoint(self, metrics_server):
        with urllib.request.urlopen("http://localhost:19090/healthz") as resp:
            assert resp.status == 200

    def test_404_for_unknown_path(self, metrics_server):
        import urllib.error
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen("http://localhost:19090/unknown")
        assert exc_info.value.code == 404

    def test_record_dht11_reading(self, metrics_server):
        metrics_server.record_reading({
            "sensor": "DHT11",
            "temperature_c": 22.5,
            "humidity_pct": 55.0,
        })
        metrics_server.set_up(True)
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            body = resp.read().decode()
        assert "arduino_sensors_temperature_celsius" in body
        assert "arduino_sensors_humidity_percent" in body
        assert "arduino_sensors_up 1.0" in body

    def test_record_ina3221_reading(self, metrics_server):
        metrics_server.record_reading({
            "sensor": "INA3221",
            "channel_1": {"bus_voltage_v": 5.0, "current_a": 0.5},
            "channel_2": {"bus_voltage_v": 3.3, "current_a": 0.1},
            "channel_3": None,
        })
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            body = resp.read().decode()
        assert "arduino_sensors_bus_voltage_volts" in body
        assert "arduino_sensors_current_amperes" in body

    def test_record_nested_ina_case_envelope(self, metrics_server):
        """Envelope do sketch lna_case.ino: secoes aninhadas dht11/ina3221."""
        metrics_server.record_reading({
            "sensor": "INA_CASE",
            "timestamp": time.time(),
            "dht11": {"t_c": 24.35, "rh": 46.8},
            "ina3221": {
                "i2c_address": "0x40",
                "channel_1": {"bus_voltage_v": 5.012, "shunt_voltage_mv": 12.34,
                              "current_a": 0.1234},
                "channel_2": {"bus_voltage_v": 5.004, "shunt_voltage_mv": 8.21,
                              "current_a": 0.0821},
                "channel_3": {"bus_voltage_v": 3.301, "shunt_voltage_mv": -2.15,
                              "current_a": -0.0215},
            },
        })
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            body = resp.read().decode()

        assert metric_value(body, "arduino_sensors_temperature_celsius",
                            sensor="DHT11") == pytest.approx(24.35)
        assert metric_value(body, "arduino_sensors_humidity_percent",
                            sensor="DHT11") == pytest.approx(46.8)
        for ch in ("1", "2", "3"):
            assert metric_value(body, "arduino_sensors_bus_voltage_volts",
                                sensor="INA3221", channel=ch) > 0
        assert metric_value(body, "arduino_sensors_current_amperes",
                            sensor="INA3221", channel="1") == pytest.approx(0.1234)
        assert metric_value(body, "arduino_sensors_readings_total",
                            sensor="DHT11") >= 1
        assert metric_value(body, "arduino_sensors_readings_total",
                            sensor="INA3221") >= 1

    def test_nested_envelope_with_null_section(self, metrics_server):
        """Secao nula (falha de sensor) nao deve impedir a outra de ser lida."""
        metrics_server.record_reading({
            "sensor": "INA_CASE",
            "dht11": None,
            "ina3221": {"channel_1": {"bus_voltage_v": 5.0, "current_a": 0.5}},
        })
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            body = resp.read().decode()

        assert metric_value(body, "arduino_sensors_bus_voltage_volts",
                            sensor="INA3221", channel="1") == pytest.approx(5.0)

    def test_set_up_false(self, metrics_server):
        metrics_server.set_up(False)
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            body = resp.read().decode()
        assert "arduino_sensors_up 0.0" in body

    def test_readings_counter(self, metrics_server):
        metrics_server.record_reading({"sensor": "DHT11"})
        metrics_server.record_reading({"sensor": "DHT11"})
        with urllib.request.urlopen("http://localhost:19090/metrics") as resp:
            body = resp.read().decode()
        assert "arduino_sensors_readings_total" in body


class TestHeartbeatMessages:
    def test_receiver_uses_routable_receiver_address(self, mocker):
        from ArduinoSensorsStream.main import SensorStreamApp

        receiver_class = mocker.patch("ArduinoSensorsStream.main.TCPReceiver")
        app = SensorStreamApp.__new__(SensorStreamApp)
        app._config = {
            "streaming": {
                "address": "tcp://0.0.0.0:5556",
                "receiver_address": "tcp://192.168.10.7:5556",
            }
        }

        app._init_receiver()

        receiver_class.assert_called_once_with(
            address="tcp://192.168.10.7:5556",
            callback=app._handle_message,
            idle_timeout_s=None,
        )

    def test_heartbeat_is_not_counted_as_reading(self) -> None:
        """Heartbeat do Pi e sinal de vida: nao pode inflar as metricas."""
        from ArduinoSensorsStream.main import SensorStreamApp

        class FakeMetrics:
            def __init__(self) -> None:
                self.readings: list[dict] = []

            def record_reading(self, reading: dict) -> None:
                self.readings.append(reading)

        class FakeStorage:
            store_raw = True

            def __init__(self) -> None:
                self.readings: list[dict] = []

            def record_reading(self, reading: dict) -> None:
                self.readings.append(reading)

        app = SensorStreamApp.__new__(SensorStreamApp)
        app._metrics = FakeMetrics()  # type: ignore[assignment]
        app._storage = FakeStorage()  # type: ignore[assignment]
        app._aggregator = None

        app._handle_message(json.dumps({"type": "heartbeat", "sensor": "HEARTBEAT"}))
        app._handle_message(json.dumps({"sensor": "DHT11", "t_c": 25.0}))

        assert len(app._metrics.readings) == 1
        assert app._metrics.readings[0]["sensor"] == "DHT11"
        assert len(app._storage.readings) == 1
        assert app._storage.readings[0]["sensor"] == "DHT11"
