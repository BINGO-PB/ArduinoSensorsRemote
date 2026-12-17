"""Lightweight Raspberry Pi health snapshot for sensor stream records."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

_MEMINFO = Path("/proc/meminfo")
_CPU_TEMP = Path("/sys/class/thermal/thermal_zone0/temp")
_NET_CLASS = Path("/sys/class/net")
_THROTTLE_FLAGS = {
    0: "undervoltage",
    1: "frequency_capped",
    2: "throttled",
    3: "soft_temperature_limit",
}


def _power_health() -> dict[str, Any]:
    try:
        result = subprocess.run(
            ["vcgencmd", "get_throttled"],
            capture_output=True,
            text=True,
            timeout=1.0,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return {"status": "unavailable", "raw": None, "current_flags": [], "historical_flags": []}

    output = result.stdout.strip()
    if result.returncode != 0 or not output.startswith("throttled="):
        return {
            "status": "unavailable",
            "raw": output or None,
            "current_flags": [],
            "historical_flags": [],
        }

    try:
        raw = int(output.partition("=")[2], 16)
    except ValueError:
        return {
            "status": "unavailable",
            "raw": output,
            "current_flags": [],
            "historical_flags": [],
        }

    current = [name for bit, name in _THROTTLE_FLAGS.items() if raw & (1 << bit)]
    historical = [
        name for bit, name in _THROTTLE_FLAGS.items() if raw & (1 << (bit + 16))
    ]
    return {
        "status": "warning" if current or historical else "ok",
        "raw": f"0x{raw:04x}",
        "current_flags": current,
        "historical_flags": historical,
    }


def _network_health() -> dict[str, Any]:
    try:
        interfaces: list[dict[str, Any]] = []
        for interface in _NET_CLASS.iterdir():
            if interface.name == "lo":
                continue
            try:
                state = (interface / "operstate").read_text(encoding="ascii").strip()
            except OSError:
                state = "unknown"
            item: dict[str, Any] = {"name": interface.name, "state": state}
            try:
                item["carrier"] = (interface / "carrier").read_text(
                    encoding="ascii"
                ).strip() == "1"
            except OSError:
                item["carrier"] = None
            interfaces.append(item)
    except OSError:
        return {"status": "unavailable", "interfaces": []}

    connected = any(
        item["state"] == "up" or item["carrier"] is True for item in interfaces
    )
    return {
        "status": "ok" if connected else "degraded",
        "interfaces": interfaces,
    }


def _memory_usage() -> dict[str, int | float] | None:
    try:
        values: dict[str, int] = {}
        for line in _MEMINFO.read_text(encoding="ascii").splitlines():
            key, raw_value = line.split(":", 1)
            if key in {"MemTotal", "MemAvailable"}:
                values[key] = int(raw_value.strip().split()[0])
        total_kb = values["MemTotal"]
        available_kb = values["MemAvailable"]
    except (OSError, KeyError, ValueError, IndexError):
        return None
    if total_kb <= 0:
        return None
    used_percent = 100.0 * (total_kb - available_kb) / total_kb
    return {
        "total_mb": round(total_kb / 1024),
        "available_mb": round(available_kb / 1024),
        "used_percent": round(used_percent, 1),
    }


def _cpu_temperature() -> float | None:
    try:
        return round(int(_CPU_TEMP.read_text(encoding="ascii").strip()) / 1000.0, 1)
    except (OSError, ValueError):
        return None


def raspberry_health(
    recording_path: Path | None = None,
    serial_status: dict[str, Any] | None = None,
    network_status: dict[str, Any] | None = None,
    recording_status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Collect inexpensive OS metrics without blocking sensor acquisition."""
    warnings: list[str] = []
    unavailable: list[str] = []
    power = _power_health()
    if power["status"] == "warning":
        warnings.extend(f"power_{flag}" for flag in power["current_flags"])
        warnings.extend(f"historical_power_{flag}" for flag in power["historical_flags"])
    elif power["status"] == "unavailable":
        unavailable.append("power")

    network = _network_health()
    if network["status"] == "degraded":
        warnings.append("no_network_interface_up")
    elif network["status"] == "unavailable":
        unavailable.append("network_interface_state")

    memory = _memory_usage()
    if memory is None:
        unavailable.append("memory")
    elif memory["used_percent"] >= 90:
        warnings.append("memory_usage_high")

    try:
        root_usage = shutil.disk_usage("/")
        root_disk = {
            "total_mb": round(root_usage.total / (1024 * 1024)),
            "free_mb": round(root_usage.free / (1024 * 1024)),
            "used_percent": round(
                100.0 * (root_usage.total - root_usage.free) / root_usage.total, 1
            ),
        }
        if root_disk["used_percent"] >= 90:
            warnings.append("root_disk_usage_high")
    except OSError:
        root_disk = None
        unavailable.append("root_disk")

    if recording_path is not None:
        try:
            recording_usage = shutil.disk_usage(recording_path)
            recording_disk = {
                "path": str(recording_path),
                "free_mb": round(recording_usage.free / (1024 * 1024)),
                "used_percent": round(
                    100.0
                    * (recording_usage.total - recording_usage.free)
                    / recording_usage.total,
                    1,
                ),
            }
            if recording_disk["used_percent"] >= 90:
                warnings.append("recording_disk_usage_high")
        except OSError:
            recording_disk = None
            unavailable.append("recording_disk")
    else:
        recording_disk = None
        unavailable.append("recording_disk")

    try:
        load_1m, load_5m, load_15m = os.getloadavg()
        cpu_count = os.cpu_count() or 1
        load = {
            "1m": round(load_1m, 2),
            "5m": round(load_5m, 2),
            "15m": round(load_15m, 2),
            "cpu_count": cpu_count,
        }
        if load_1m / cpu_count >= 1.5:
            warnings.append("cpu_load_high")
    except (AttributeError, OSError):
        load = None
        unavailable.append("cpu_load")

    cpu_temp = _cpu_temperature()
    if cpu_temp is None:
        unavailable.append("cpu_temperature")
    elif cpu_temp >= 80:
        warnings.append("cpu_temperature_high")

    if serial_status is None:
        serial_status = {"status": "unavailable"}
        unavailable.append("arduino_usb_serial")
    if network_status is None:
        network_status = {"status": "unavailable"}
        unavailable.append("tcp_publisher")
    if recording_status is None:
        recording_status = {"status": "unavailable"}
        unavailable.append("local_recording")

    component_statuses = {
        serial_status.get("status"),
        network_status.get("status"),
        recording_status.get("status"),
        power["status"],
        network["status"],
    }
    if warnings or "warning" in component_statuses or "degraded" in component_statuses:
        status = "warning"
    elif (
        unavailable
        or component_statuses & {"unavailable", "partial", "starting"}
    ):
        status = "partial"
    else:
        status = "ok"

    return {
        "status": status,
        "hostname": os.uname().nodename if hasattr(os, "uname") else None,
        "uptime_seconds": round(time.monotonic()),
        "power": power,
        "cpu_load": load,
        "memory": memory,
        "root_disk": root_disk,
        "recording_disk": recording_disk,
        "cpu_temperature_c": cpu_temp,
        "usb_serial": serial_status,
        "network_interface": network,
        "tcp_publisher": network_status,
        "recording": recording_status,
        "warnings": warnings,
        "unavailable_metrics": unavailable,
    }
