"""TCP-based publisher and receiver for sensor data streaming."""

from __future__ import annotations

import json
import logging
import socket
import threading
from typing import Callable

logger = logging.getLogger(__name__)

_DEFAULT_HOST = "0.0.0.0"
_DEFAULT_PORT = 5556
_ENCODING = "utf-8"
_DELIMITER = b"\n"


def _parse_address(address: str) -> tuple[str, int]:
    """Parse ``"tcp://host:port"`` or ``"host:port"`` into ``(host, port)``."""
    address = address.replace("tcp://", "")
    host, _, port_str = address.rpartition(":")
    return (host or _DEFAULT_HOST, int(port_str) if port_str else _DEFAULT_PORT)


class TCPPublisher:
    """TCP server that pushes newline-delimited sensor readings to connected clients.

    Args:
        address: Bind address, e.g. ``"tcp://0.0.0.0:5556"``.
    """

    def __init__(self, address: str = f"tcp://{_DEFAULT_HOST}:{_DEFAULT_PORT}") -> None:
        self._host, self._port = _parse_address(address)
        self._server_socket: socket.socket | None = None
        self._clients: list[socket.socket] = []
        self._lock = threading.Lock()
        self._accept_thread: threading.Thread | None = None
        self._running = False

    def start(self) -> None:
        """Bind the server socket and start accepting connections."""
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self._host, self._port))
        self._server_socket.listen(5)
        self._running = True
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()
        logger.info("TCPPublisher listening on %s:%d", self._host, self._port)

    def publish(self, message: str) -> None:
        """Send a message to all connected clients.

        Args:
            message: UTF-8 sensor reading string (JSON).
        """
        # Validate and normalize to JSON to guarantee the wire format is JSON.
        try:
            obj = json.loads(message)
        except json.JSONDecodeError:
            logger.warning("Dropping non-JSON message in TCPPublisher.publish(): %r", message)
            return

        json_line = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
        data = (json_line + "\n").encode(_ENCODING)

        with self._lock:
            dead: list[socket.socket] = []
            for client in self._clients:
                try:
                    client.sendall(data)
                except OSError:
                    dead.append(client)
            for client in dead:
                self._clients.remove(client)
                client.close()

    def stop(self) -> None:
        """Close all client connections and the server socket."""
        self._running = False
        if self._server_socket:
            self._server_socket.close()
            self._server_socket = None
        with self._lock:
            for client in self._clients:
                client.close()
            self._clients.clear()
        if self._accept_thread:
            self._accept_thread.join(timeout=2)
        logger.info("TCPPublisher stopped.")

    def _accept_loop(self) -> None:
        assert self._server_socket is not None
        while self._running:
            try:
                client_sock, addr = self._server_socket.accept()
                logger.info("TCP client connected from %s", addr)
                with self._lock:
                    self._clients.append(client_sock)
            except OSError:
                break


class TCPReceiver:
    """TCP client that receives newline-delimited sensor readings.

    Args:
        address: Server address, e.g. ``"tcp://raspberrypi.local:5556"``.
        callback: Called with each received message string.
    """

    def __init__(
        self,
        address: str = f"tcp://localhost:{_DEFAULT_PORT}",
        callback: Callable[[str], None] | None = None,
    ) -> None:
        self._host, self._port = _parse_address(address)
        self._callback = callback
        self._socket: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._running = False

    def start(self) -> None:
        """Connect to the publisher and start the receiving thread."""
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.connect((self._host, self._port))
        self._running = True
        self._thread = threading.Thread(target=self._receive_loop, daemon=True)
        self._thread.start()
        logger.info("TCPReceiver connected to %s:%d", self._host, self._port)

    def stop(self) -> None:
        """Disconnect and stop the receiving thread."""
        self._running = False
        if self._socket:
            self._socket.close()
            self._socket = None
        if self._thread:
            self._thread.join(timeout=2)
        logger.info("TCPReceiver stopped.")

    def _receive_loop(self) -> None:
        assert self._socket is not None
        buf = b""
        while self._running:
            try:
                chunk = self._socket.recv(4096)
                if not chunk:
                    break
                buf += chunk
                while _DELIMITER in buf:
                    line, buf = buf.split(_DELIMITER, 1)
                    msg = line.decode(_ENCODING, errors="replace")
                    if self._callback:
                        self._callback(msg)
            except OSError:
                break