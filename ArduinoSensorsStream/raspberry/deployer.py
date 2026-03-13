"""Deploy the sensor-stream payload to a Raspberry Pi over SSH."""

from __future__ import annotations

import asyncio
import getpass
import logging
import os
import posixpath
import tarfile
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

import asyncssh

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
        self._client: asyncssh.SSHClientConnection | None = None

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
        asyncio.run(self._connect_async())

    async def _connect_async(self) -> None:
        logger.info("Connecting to %s@%s:%d", self.user, self.host, self.port)

        # If no key is configured, prompt for password
        password: str | None = None
        client_keys: list[str] | None = None

        if self.ssh_key:
            client_keys = [self.ssh_key]
        else:
            password = getpass.getpass(f"SSH password for {self.user}@{self.host}: ")

        self._client = await asyncssh.connect(
            host=self.host,
            port=self.port,
            username=self.user,
            client_keys=client_keys,
            password=password,
            known_hosts=None,  # NOTE: relaxes known_hosts checking
        )

        logger.info("SSH connection established.")

    def disconnect(self) -> None:
        """Close the SSH connection."""
        asyncio.run(self._disconnect_async())

    async def _disconnect_async(self) -> None:
        if self._client is not None:
            self._client.close()
            try:
                await self._client.wait_closed()
            finally:
                self._client = None

    def deploy_payload(self) -> None:
        """Package the payload directory and upload it to the Raspberry Pi."""
        self._require_connection()

        if not _PAYLOAD_SOURCE.exists():
            raise FileNotFoundError(f"Payload source directory not found: {_PAYLOAD_SOURCE}")

        server_py = _PAYLOAD_SOURCE / "server.py"
        if not server_py.exists():
            raise FileNotFoundError(f"Payload entrypoint not found: {server_py}")

        logger.info("Packaging payload from %s", _PAYLOAD_SOURCE)
        with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp:
            archive_path = tmp.name

        try:
            with tarfile.open(archive_path, "w:gz") as tar:
                tar.add(_PAYLOAD_SOURCE, arcname="payload")

            # Ensure remote folder exists
            self._exec(f"mkdir -p {self.remote_dir}")

            remote_archive = str(PurePosixPath(self.remote_dir) / "payload.tar.gz")

            # Upload using SFTP (asyncssh)
            asyncio.run(self._put_file_async(archive_path, remote_archive))

            self._exec(f"cd {self.remote_dir} && tar -xzf payload.tar.gz && rm payload.tar.gz")

            # Keep only what's required for payload runtime
            self._exec("pip3 install --quiet pyfirmata2")

            logger.info("Payload deployed to %s:%s", self.host, self.remote_dir)
        finally:
            os.unlink(archive_path)

    async def _put_file_async(self, local_path: str, remote_path: str) -> None:
        self._require_connection()
        assert self._client is not None
        async with self._client.start_sftp_client() as sftp:
            await sftp.put(local_path, remote_path)

    def start_server(self, settings_content: str) -> None:
        """Write settings and start the payload server on the Raspberry Pi.

        Args:
            settings_content: Raw TOML content of settings.toml to write on the Pi.
        """
        self._require_connection()

        if "[streaming]" not in settings_content:
            logger.warning("settings.toml does not contain a [streaming] section.")

        # Ensure remote folder exists (start_server may be called without deploy_payload)
        self._exec(f"mkdir -p {self.remote_dir}")

        settings_remote = str(PurePosixPath(self.remote_dir) / "settings.toml")
        pid_remote = str(PurePosixPath(self.remote_dir) / "server.pid")
        log_remote = str(PurePosixPath(self.remote_dir) / "server.log")

        self._write_remote_file(settings_remote, settings_content)

        # Clean stale pid file
        self._exec(f"rm -f {pid_remote}")

        cmd = (
            f"cd {self.remote_dir} && "
            f"nohup python3 payload/server.py "
            f"--config {settings_remote} "
            f"--pid-file {pid_remote} "
            f"> {log_remote} 2>&1 &"
        )

        logger.info("Starting payload server on %s", self.host)
        self._exec(cmd)

        # Ensure PID file was created
        self._exec(f"test -s {pid_remote}")

        logger.info("Payload server started. PID file: %s  Log: %s", pid_remote, log_remote)

    def stop_server(self) -> None:
        """Stop the payload server running on the Raspberry Pi (graceful, PID-based)."""
        self._require_connection()

        pid_remote = str(PurePosixPath(self.remote_dir) / "server.pid")

        # Stop = graceful only (SIGTERM + wait). No SIGKILL fallback.
        cmd = (
            f"set -e; "
            f"PID_FILE='{pid_remote}'; "
            f"if [ ! -f \"$PID_FILE\" ]; then "
            f"  echo 'PID file not found, server may not be running.'; exit 0; "
            f"fi; "
            f"PID=$(cat \"$PID_FILE\" || true); "
            f"if [ -z \"$PID\" ]; then "
            f"  echo 'Empty PID file. Removing.'; rm -f \"$PID_FILE\"; exit 0; "
            f"fi; "
            f"if kill -0 \"$PID\" 2>/dev/null; then "
            f"  echo \"Stopping server PID=$PID\"; "
            f"  kill -TERM \"$PID\" || true; "
            f"  for i in 1 2 3 4 5 6 7 8 9 10; do "
            f"    if kill -0 \"$PID\" 2>/dev/null; then sleep 0.3; else break; fi; "
            f"  done; "
            f"  if kill -0 \"$PID\" 2>/dev/null; then "
            f"    echo 'Process is still running after stop request. Not forcing kill.'; "
            f"    exit 0; "
            f"  fi; "
            f"else "
            f"  echo 'PID not running. Cleaning PID file.'; "
            f"fi; "
            f"rm -f \"$PID_FILE\"; "
            f"echo 'Server stopped.'"
        )

        self._exec(cmd)
        logger.info("Payload server stopped.")

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _require_connection(self) -> None:
        if self._client is None:
            raise RuntimeError("Not connected. Call connect() first.")

    def _exec(self, cmd: str) -> str:
        return asyncio.run(self._exec_async(cmd))

    async def _exec_async(self, cmd: str) -> str:
        self._require_connection()
        assert self._client is not None
        logger.debug("SSH exec: %s", cmd)

        result = await self._client.run(cmd, check=False)
        if result.exit_status != 0:
            raise RuntimeError(
                f"Remote command failed (exit {result.exit_status}): {cmd}\n"
                f"stdout: {result.stdout}\n"
                f"stderr: {result.stderr}"
            )
        return result.stdout

    def _write_remote_file(self, remote_path: str, content: str) -> None:
        asyncio.run(self._write_remote_file_async(remote_path, content))

    async def _write_remote_file_async(self, remote_path: str, content: str) -> None:
        self._require_connection()
        assert self._client is not None

        async with self._client.start_sftp_client() as sftp:
            async with sftp.open(remote_path, "w") as fh:
                await fh.write(content)