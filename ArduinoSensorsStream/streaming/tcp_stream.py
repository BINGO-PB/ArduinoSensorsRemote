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
# Um consumidor que para de ler nao pode travar o laco de aquisicao: com
# timeout, o cliente e descartado em vez de bloquear o sendall indefinidamente.
_SEND_TIMEOUT_S = 5.0
_CONNECT_TIMEOUT_S = 5.0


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
        self._messages_published = 0
        self._send_errors = 0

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
                except (OSError, socket.timeout):
                    self._send_errors += 1
                    dead.append(client)
                else:
                    self._messages_published += 1
            for client in dead:
                self._clients.remove(client)
                client.close()

    def health_snapshot(self) -> dict[str, int | str | bool]:
        """Report listener and connected-consumer state for stream diagnostics."""
        with self._lock:
            clients = len(self._clients)
            send_errors = self._send_errors
            published = self._messages_published
        status = (
            "degraded" if not self._running
            else "warning" if clients == 0 or send_errors > 0
            else "ok"
        )
        return {
            "status": status,
            "listening": self._running,
            "connected_clients": clients,
            "client_connection": "connected" if clients else "no_client",
            "messages_delivered": published,
            "send_errors": send_errors,
        }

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
                client_sock.settimeout(_SEND_TIMEOUT_S)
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
        reconnect_initial_s: float = 1.0,
        reconnect_max_s: float = 15.0,
        idle_timeout_s: float | None = None,
    ) -> None:
        self._host, self._port = _parse_address(address)
        self._callback = callback
        self._reconnect_initial_s = reconnect_initial_s
        self._reconnect_max_s = reconnect_max_s
        # Sem dados por mais que isso, a conexao e considerada morta (queda sem
        # FIN, p.ex. Pi sem energia) e o receptor reconecta.
        self._idle_timeout_s = idle_timeout_s
        self._socket: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._running = False
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

    def start(self) -> None:
        """Start receiving; connects (and reconnects) in the background.

        Uma primeira tentativa e feita de forma sincrona. Se o publicador ainda
        nao estiver ouvindo (por exemplo, o servidor do Pi esta iniciando), a
        falha nao e fatal: o receptor continua tentando com espera crescente.
        """
        self._stop_event.clear()
        self._running = True
        first = self._try_connect()
        self._thread = threading.Thread(
            target=self._run, args=(first,), name="tcp-receiver", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        """Disconnect and stop the receiving thread."""
        self._running = False
        self._stop_event.set()
        self._close_socket()
        if self._thread:
            self._thread.join(timeout=2)
            self._thread = None
        logger.info("TCPReceiver stopped.")

    def _close_socket(self) -> None:
        with self._lock:
            sock, self._socket = self._socket, None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()

    def _try_connect(self) -> bool:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(_CONNECT_TIMEOUT_S)
        try:
            sock.connect((self._host, self._port))
        except OSError as exc:
            sock.close()
            logger.warning(
                "TCPReceiver nao conseguiu conectar a %s:%d (%s).",
                self._host, self._port, exc.__class__.__name__,
            )
            return False
        sock.settimeout(self._idle_timeout_s)
        with self._lock:
            if not self._running:
                sock.close()
                return False
            self._socket = sock
        logger.info("TCPReceiver connected to %s:%d", self._host, self._port)
        return True

    def _run(self, connected: bool) -> None:
        delay = self._reconnect_initial_s
        while self._running:
            if not connected:
                if self._stop_event.wait(delay):
                    break
                delay = min(delay * 2, self._reconnect_max_s)
                connected = self._try_connect()
                continue

            delay = self._reconnect_initial_s
            self._receive_loop()
            self._close_socket()
            connected = False
            if self._running:
                logger.warning(
                    "TCPReceiver perdeu a conexao com %s:%d; reconectando ...",
                    self._host, self._port,
                )

    def _receive_loop(self) -> None:
        sock = self._socket
        if sock is None:
            return
        buf = b""
        while self._running:
            try:
                chunk = sock.recv(4096)
            except socket.timeout:
                logger.warning(
                    "TCPReceiver sem dados ha %.0f s; considerando a conexao perdida.",
                    self._idle_timeout_s or 0.0,
                )
                return
            except OSError:
                return
            if not chunk:
                return
            buf += chunk
            while _DELIMITER in buf:
                line, buf = buf.split(_DELIMITER, 1)
                msg = line.decode(_ENCODING, errors="replace")
                if self._callback:
                    try:
                        self._callback(msg)
                    except Exception:
                        logger.exception("TCPReceiver callback failed.")
