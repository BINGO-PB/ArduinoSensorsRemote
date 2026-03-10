"""Deploy StandardFirmata (or a custom sketch) to an Arduino using arduino-cli."""

from __future__ import annotations

import logging
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Minimal Arduino sketch that loads StandardFirmata.
# arduino-cli will compile this together with the Firmata library.
_FIRMATA_SKETCH = """\
#include <Firmata.h>

void setup() {
    Firmata.setFirmwareVersion(FIRMATA_FIRMWARE_MAJOR_VERSION, FIRMATA_FIRMWARE_MINOR_VERSION);
    Firmata.begin(57600);
}

void loop() {
    while (Firmata.available()) {
        Firmata.processInput();
    }
}
"""


class ArduinoDeployer:
    """Compile and upload a StandardFirmata sketch to an Arduino.

    Args:
        config: The ``[arduino]`` section of the settings.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self.fqbn: str = config.get("fqbn", "arduino:avr:uno")
        self.port: str = config.get("port", "/dev/ttyUSB0")
        self.baud_rate: int = int(config.get("baud_rate", 57600))
        cli_path: str = config.get("cli_path", "")
        self.cli: str = cli_path if cli_path else "arduino-cli"
        self.libraries: list[str] = config.get("libraries", ["Firmata"])

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def install_libraries(self) -> None:
        """Install required Arduino libraries via arduino-cli."""
        for lib in self.libraries:
            logger.info("Installing Arduino library: %s", lib)
            self._run(["lib", "install", lib])

    def deploy(self, sketch_path: str | Path | None = None) -> None:
        """Compile and upload the Firmata sketch to the Arduino.

        Args:
            sketch_path: Optional path to a custom ``.ino`` sketch directory.
                         When *None* the built-in StandardFirmata sketch is used.
        """
        if sketch_path is None:
            self._deploy_builtin()
        else:
            self._compile_and_upload(Path(sketch_path))

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _deploy_builtin(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            sketch_dir = Path(tmpdir) / "StandardFirmataCustom"
            sketch_dir.mkdir()
            sketch_file = sketch_dir / "StandardFirmataCustom.ino"
            sketch_file.write_text(_FIRMATA_SKETCH)
            self._compile_and_upload(sketch_dir)

    def _compile_and_upload(self, sketch_dir: Path) -> None:
        logger.info("Compiling sketch in %s for board %s", sketch_dir, self.fqbn)
        self._run(["compile", "--fqbn", self.fqbn, str(sketch_dir)])

        logger.info("Uploading sketch to %s (port %s)", self.fqbn, self.port)
        self._run(
            ["upload", "--fqbn", self.fqbn, "--port", self.port, str(sketch_dir)]
        )
        logger.info("Upload complete.")

    def _run(self, args: list[str]) -> subprocess.CompletedProcess[str]:
        cmd = [self.cli] + args
        logger.debug("Running: %s", " ".join(cmd))
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            raise RuntimeError(
                f"arduino-cli command failed: {' '.join(cmd)}\n"
                f"stdout: {result.stdout}\n"
                f"stderr: {result.stderr}"
            )
        return result
