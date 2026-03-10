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

    def test_streaming_section(self):
        config = load_settings(SETTINGS_TOML)
        streaming = config["streaming"]
        assert streaming["protocol"] in ("zmq", "tcp")

    def test_metrics_section(self):
        config = load_settings(SETTINGS_TOML)
        metrics = config["metrics"]
        assert "port" in metrics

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
protocol = "zmq"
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
            "streaming": {"protocol": "zmq"},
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
