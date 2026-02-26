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
