"""Deploy the sensor-stream payload to a Raspberry Pi over SSH."""

from __future__ import annotations

import logging
import os
import tarfile
import tempfile
from pathlib import Path
from typing import Any

import paramiko

logger = logging.getLogger(__name__)

# Directory containing the payload source (relative to this file)
_PAYLOAD_SOURCE = Path(__file__).parent / "payload"


class RaspberryDeployer:
    """SSH-based deployer that copies the payload to a Raspberry Pi and starts it.

    Args:
        config: The ``[raspberry]`` section of the settings.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self.host: str = config["host"]
        self.port: int = int(config.get("ssh_port", 22))
        self.user: str = config.get("user", "pi")
        self.ssh_key: str = config.get("ssh_key", "")
        self.remote_dir: str = config.get("remote_dir", "/home/pi/arduino_sensors_stream")
        self._auto_add_host_key: bool = bool(config.get("auto_add_host_key", False))
        self._client: paramiko.SSHClient | None = None

    # ------------------------------------------------------------------
    # Context manager support
    # ------------------------------------------------------------------

    def __enter__(self) -> "RaspberryDeployer":
        self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.disconnect()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def connect(self) -> None:
        """Open an SSH connection to the Raspberry Pi."""
        logger.info("Connecting to %s@%s:%d", self.user, self.host, self.port)
        client = paramiko.SSHClient()
        client.load_system_host_keys()
        if self._auto_add_host_key:
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        else:
            client.set_missing_host_key_policy(paramiko.RejectPolicy())
        connect_kwargs: dict[str, Any] = {
            "hostname": self.host,
            "port": self.port,
            "username": self.user,
        }
        if self.ssh_key:
            connect_kwargs["key_filename"] = self.ssh_key
        client.connect(**connect_kwargs)
        self._client = client
        logger.info("SSH connection established.")

    def disconnect(self) -> None:
        """Close the SSH connection."""
        if self._client is not None:
            self._client.close()
            self._client = None

    def deploy_payload(self) -> None:
        """Package the payload directory and upload it to the Raspberry Pi."""
        self._require_connection()
        logger.info("Packaging payload from %s", _PAYLOAD_SOURCE)
        with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp:
            archive_path = tmp.name

        try:
            with tarfile.open(archive_path, "w:gz") as tar:
                tar.add(_PAYLOAD_SOURCE, arcname="payload")

            sftp = self._client.open_sftp()  # type: ignore[union-attr]
            remote_archive = f"{self.remote_dir}/payload.tar.gz"
            self._exec(f"mkdir -p {self.remote_dir}")
            sftp.put(archive_path, remote_archive)
            sftp.close()

            self._exec(
                f"cd {self.remote_dir} && tar -xzf payload.tar.gz && rm payload.tar.gz"
            )
            self._exec(
                f"pip3 install --quiet pyfirmata2 pyzmq prometheus-client",
            )
            logger.info("Payload deployed to %s:%s", self.host, self.remote_dir)
        finally:
            os.unlink(archive_path)

    def start_server(self, settings_content: str) -> None:
        """Write settings and start the payload server on the Raspberry Pi.

        Args:
            settings_content: Raw TOML content of settings.toml to write on the Pi.
        """
        self._require_connection()
        settings_remote = f"{self.remote_dir}/settings.toml"
        self._write_remote_file(settings_remote, settings_content)
        cmd = (
            f"cd {self.remote_dir} && "
            f"nohup python3 payload/server.py --config {settings_remote} "
            f"> {self.remote_dir}/server.log 2>&1 &"
        )
        logger.info("Starting payload server on %s", self.host)
        self._exec(cmd)
        logger.info("Payload server started.")

    def stop_server(self) -> None:
        """Stop the payload server running on the Raspberry Pi."""
        self._require_connection()
        self._exec("pkill -f 'python3.*payload/server.py' || true")
        logger.info("Payload server stopped.")

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _require_connection(self) -> None:
        if self._client is None:
            raise RuntimeError("Not connected. Call connect() first.")

    def _exec(self, cmd: str) -> str:
        assert self._client is not None
        logger.debug("SSH exec: %s", cmd)
        _, stdout, stderr = self._client.exec_command(cmd)
        out = stdout.read().decode()
        err = stderr.read().decode()
        exit_code = stdout.channel.recv_exit_status()
        if exit_code != 0:
            raise RuntimeError(
                f"Remote command failed (exit {exit_code}): {cmd}\n"
                f"stdout: {out}\nstderr: {err}"
            )
        return out

    def _write_remote_file(self, remote_path: str, content: str) -> None:
        assert self._client is not None
        sftp = self._client.open_sftp()
        with sftp.open(remote_path, "w") as fh:
            fh.write(content)
        sftp.close()
