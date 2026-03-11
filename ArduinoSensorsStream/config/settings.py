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
    """Load configuration from a TOML file.

    Args:
        path: Path to the settings.toml file.  If *None* the file is looked up
              in the following order:
              1. ``settings.toml`` in the current working directory.
              2. The ``settings.toml`` shipped alongside the package.

    Returns:
        Parsed configuration as a nested dictionary.

    Raises:
        FileNotFoundError: When no settings file can be located.
    """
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
    known_sensors = {"dht11", "ina3221"}
    for sensor in active_sensors:
        if sensor not in known_sensors:
            raise ValueError(
                f"Unknown sensor '{sensor}'. Supported sensors: {sorted(known_sensors)}"
            )
