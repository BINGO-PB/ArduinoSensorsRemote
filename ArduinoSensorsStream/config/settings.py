"""Configuration loading from settings.toml."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib  # type: ignore[no-redef]


DEFAULT_SETTINGS_PATH = Path(__file__).parent.parent.parent / "settings.toml"


def load_settings(path: str | Path | None = None) -> dict[str, Any]:
    """Load configuration from a TOML file."""
    if path is None:
        cwd_path = Path.cwd() / "settings.toml"
        if cwd_path.exists():
            path = cwd_path
        elif DEFAULT_SETTINGS_PATH.exists():
            path = DEFAULT_SETTINGS_PATH
        else:
            raise FileNotFoundError(
                "No settings.toml found. Provide a path or place settings.toml in the "
                "working directory."
            )

    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Settings file not found: {path}")

    with path.open("rb") as fh:
        config = tomllib.load(fh)

    _validate(config)
    return config


def _validate(config: dict[str, Any]) -> None:
    """Perform basic validation on the loaded configuration."""
    required_sections = ["arduino", "raspberry", "sensors", "streaming", "metrics"]
    for section in required_sections:
        if section not in config:
            raise ValueError(f"Missing required configuration section: [{section}]")

    streaming_protocol = config.get("streaming", {}).get("protocol", "tcp")
    if streaming_protocol != "tcp":
        raise ValueError(
            f"streaming.protocol must be 'tcp' (zmq no longer supported), got '{streaming_protocol}'"
        )

    active_sensors = config.get("sensors", {}).get("active", [])

    # ADICIONADO serial_json
    known_sensors = {"dht11", "ina3221", "serial_json"}

    for sensor in active_sensors:
        if sensor not in known_sensors:
            raise ValueError(
                f"Unknown sensor '{sensor}'. Supported sensors: {sorted(known_sensors)}"
            )

    database = config.get("database", {})
    if database.get("enabled", False):
        required_database_options = ("host", "port", "dbname", "user", "password_env")
        missing_options = [
            option for option in required_database_options if option not in database
        ]
        if missing_options:
            raise ValueError(
                "Missing database configuration options: "
                + ", ".join(missing_options)
            )

        store_raw = database.get("store_raw", True)
        if not isinstance(store_raw, bool):
            raise ValueError("database.store_raw must be a boolean")

        window_s = database.get("aggregate_window_s", 0)
        if isinstance(window_s, bool) or not isinstance(window_s, int) or window_s < 0:
            raise ValueError(
                "database.aggregate_window_s must be an integer >= 0 (seconds)"
            )

        min_samples = database.get("aggregate_min_samples", 1)
        if (
            isinstance(min_samples, bool)
            or not isinstance(min_samples, int)
            or min_samples < 0
        ):
            raise ValueError(
                "database.aggregate_min_samples must be an integer >= 0"
            )

        if not store_raw and window_s == 0:
            raise ValueError(
                "database: store_raw=false com aggregate_window_s=0 nao gravaria "
                "nada no banco"
            )

