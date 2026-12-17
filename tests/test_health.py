"""Tests for Raspberry health snapshots."""

from __future__ import annotations

import subprocess

from ArduinoSensorsStream.raspberry.payload import health as health_module
from ArduinoSensorsStream.raspberry.payload.health import _power_health, raspberry_health


def test_health_snapshot_has_status_and_resource_indicators() -> None:
    health = raspberry_health(
        serial_status={"status": "ok"},
        network_status={"status": "ok", "connected_clients": 1},
        recording_status={"status": "ok"},
    )

    assert health["status"] in {"ok", "partial", "warning"}
    assert health["uptime_seconds"] >= 0
    assert "cpu_load" in health
    assert "memory" in health
    assert "root_disk" in health
    assert "recording_disk" in health
    assert "cpu_temperature_c" in health
    assert "power" in health
    assert "usb_serial" in health
    assert "network_interface" in health
    assert "tcp_publisher" in health
    assert "recording" in health
    assert isinstance(health["warnings"], list)
    assert isinstance(health["unavailable_metrics"], list)


def test_power_health_decodes_current_and_historical_undervoltage(monkeypatch) -> None:
    monkeypatch.setattr(
        health_module.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(
            args[0], 0, stdout="throttled=0x10001\n", stderr=""
        ),
    )

    power = _power_health()

    assert power["status"] == "warning"
    assert power["raw"] == "0x10001"
    assert power["current_flags"] == ["undervoltage"]
    assert power["historical_flags"] == ["undervoltage"]


def test_health_propagates_device_and_network_warnings(monkeypatch) -> None:
    monkeypatch.setattr(
        health_module, "_power_health",
        lambda: {
            "status": "warning",
            "raw": "0x1",
            "current_flags": ["undervoltage"],
            "historical_flags": [],
        },
    )
    monkeypatch.setattr(
        health_module, "_network_health",
        lambda: {"status": "ok", "interfaces": [{"name": "eth0", "state": "up"}]},
    )

    health = raspberry_health(
        serial_status={"status": "ok"},
        network_status={"status": "warning", "connected_clients": 0},
        recording_status={"status": "ok"},
    )

    assert health["status"] == "warning"
    assert "power_undervoltage" in health["warnings"]
    assert health["tcp_publisher"]["connected_clients"] == 0
