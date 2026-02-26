"""Tests for ArduinoDeployer."""

from __future__ import annotations

import subprocess
from unittest.mock import MagicMock, patch, call

import pytest

from ArduinoSensorsStream.arduino.deployer import ArduinoDeployer


@pytest.fixture
def deployer():
    cfg = {
        "fqbn": "arduino:avr:uno",
        "port": "/dev/ttyUSB0",
        "baud_rate": 57600,
        "cli_path": "",
        "libraries": ["Firmata"],
    }
    return ArduinoDeployer(cfg)


class TestArduinoDeployer:
    def test_init_defaults(self, deployer):
        assert deployer.fqbn == "arduino:avr:uno"
        assert deployer.port == "/dev/ttyUSB0"
        assert deployer.baud_rate == 57600
        assert deployer.cli == "arduino-cli"
        assert deployer.libraries == ["Firmata"]

    def test_custom_cli_path(self):
        cfg = {
            "fqbn": "arduino:avr:uno",
            "port": "/dev/ttyUSB0",
            "baud_rate": 57600,
            "cli_path": "/usr/local/bin/arduino-cli",
            "libraries": [],
        }
        d = ArduinoDeployer(cfg)
        assert d.cli == "/usr/local/bin/arduino-cli"

    def test_install_libraries(self, deployer):
        mock_result = MagicMock(returncode=0)
        with patch("subprocess.run", return_value=mock_result) as mock_run:
            deployer.install_libraries()
            mock_run.assert_called_once_with(
                ["arduino-cli", "lib", "install", "Firmata"],
                capture_output=True,
                text=True,
            )

    def test_run_raises_on_failure(self, deployer):
        mock_result = MagicMock(
            returncode=1, stdout="", stderr="command not found"
        )
        with patch("subprocess.run", return_value=mock_result):
            with pytest.raises(RuntimeError, match="arduino-cli command failed"):
                deployer._run(["lib", "install", "Firmata"])

    def test_deploy_builtin_creates_temp_sketch(self, deployer):
        mock_result = MagicMock(returncode=0)
        with patch("subprocess.run", return_value=mock_result) as mock_run:
            deployer.deploy()
            # Should call compile then upload
            assert mock_run.call_count == 2
            compile_call = mock_run.call_args_list[0]
            upload_call = mock_run.call_args_list[1]
            assert "compile" in compile_call[0][0]
            assert "upload" in upload_call[0][0]

    def test_deploy_custom_sketch(self, deployer, tmp_path):
        sketch_dir = tmp_path / "MySketch"
        sketch_dir.mkdir()
        mock_result = MagicMock(returncode=0)
        with patch("subprocess.run", return_value=mock_result) as mock_run:
            deployer.deploy(sketch_dir)
            assert mock_run.call_count == 2
