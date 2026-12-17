"""Tests for config/settings.py."""

from __future__ import annotations

import pytest
from pathlib import Path

from ArduinoSensorsStream.config.settings import load_settings, _validate


SETTINGS_TOML = Path(__file__).parent.parent / "settings.toml"


class TestLoadSettings:
    def test_load_default_settings(self):
        config = load_settings(SETTINGS_TOML)
        assert "arduino" in config
        assert "raspberry" in config
        assert "sensors" in config
        assert "streaming" in config
        assert "metrics" in config

    def test_arduino_section(self):
        config = load_settings(SETTINGS_TOML)
        arduino = config["arduino"]
        assert "fqbn" in arduino
        assert "port" in arduino
        assert "baud_rate" in arduino

    def test_sensors_section(self):
        config = load_settings(SETTINGS_TOML)
        sensors = config["sensors"]
        assert "active" in sensors
        assert "dht11" in sensors
        assert "ina3221" in sensors

    def test_raw_measurement_cadence(self):
        config = load_settings(SETTINGS_TOML)
        assert config["sensors"]["serial_json"]["timeout"] > 60
        assert "storage" not in config

    def test_streaming_section(self):
        config = load_settings(SETTINGS_TOML)
        streaming = config["streaming"]
        assert streaming["protocol"] == "tcp"
        assert streaming["receiver_address"] == "tcp://192.168.10.7:5556"

    def test_metrics_section(self):
        config = load_settings(SETTINGS_TOML)
        metrics = config["metrics"]
        assert "port" in metrics

    def test_database_section(self):
        config = load_settings(SETTINGS_TOML)
        database = config["database"]
        assert database["enabled"] is True
        assert database["password_env"] == "SENSOR_DB_PASSWORD"

    def test_file_not_found(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            load_settings(tmp_path / "nonexistent.toml")

    def test_custom_path(self, tmp_path):
        toml_content = """\
[arduino]
fqbn = "arduino:avr:nano"
port = "/dev/ttyUSB0"
baud_rate = 57600

[raspberry]
host = "192.168.1.100"

[sensors]
active = ["dht11"]

[sensors.dht11]
model = "DHT11"
pin = 2
interval = 1.0

[streaming]
protocol = "tcp"
address = "tcp://0.0.0.0:5555"

topic = "sensors"

[metrics]
port = 9090
"""
        cfg_file = tmp_path / "settings.toml"
        cfg_file.write_text(toml_content)
        config = load_settings(cfg_file)
        assert config["arduino"]["fqbn"] == "arduino:avr:nano"


class TestValidate:
    def test_missing_section_raises(self):
        with pytest.raises(ValueError, match="Missing required configuration section"):
            _validate({})

    def test_invalid_streaming_protocol(self):
        config = {
            "arduino": {},
            "raspberry": {},
            "sensors": {},
            "streaming": {"protocol": "mqtt"},
            "metrics": {},
        }
        with pytest.raises(ValueError, match="streaming.protocol must be"):
            _validate(config)

    def test_unknown_sensor_raises(self):
        config = {
            "arduino": {},
            "raspberry": {},
            "sensors": {"active": ["bme280"]},
            "streaming": {"protocol": "tcp"},
            "metrics": {},
        }
        with pytest.raises(ValueError, match="Unknown sensor"):
            _validate(config)

    def test_valid_config_passes(self):
        config = {
            "arduino": {},
            "raspberry": {},
            "sensors": {"active": ["dht11", "ina3221"]},
            "streaming": {"protocol": "tcp"},
            "metrics": {},
        }
        _validate(config)  # Should not raise

    def _database_config(self, **extra):
        return {
            "arduino": {},
            "raspberry": {},
            "sensors": {},
            "streaming": {"protocol": "tcp"},
            "metrics": {},
            "database": {
                "enabled": True,
                "host": "localhost",
                "port": 5432,
                "dbname": "sensors",
                "user": "sensor_writer",
                "password_env": "TEST_SENSOR_DB_PASSWORD",
                **extra,
            },
        }

    def test_accepts_aggregation_settings(self):
        _validate(self._database_config(aggregate_window_s=600, aggregate_min_samples=5))

    def test_rejects_invalid_aggregate_window(self):
        with pytest.raises(ValueError, match="aggregate_window_s"):
            _validate(self._database_config(aggregate_window_s=-10))

    def test_rejects_aggregation_disabled_with_raw_disabled(self):
        with pytest.raises(ValueError, match="nao gravaria"):
            _validate(
                self._database_config(store_raw=False, aggregate_window_s=0)
            )

    def test_enabled_database_requires_connection_options(self):
        config = {
            "arduino": {},
            "raspberry": {},
            "sensors": {},
            "streaming": {"protocol": "tcp"},
            "metrics": {},
            "database": {"enabled": True},
        }
        with pytest.raises(ValueError, match="Missing database configuration options"):
            _validate(config)
