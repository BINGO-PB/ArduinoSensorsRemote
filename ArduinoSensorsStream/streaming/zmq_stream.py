"""ZMQ-based publisher and subscriber for sensor data streaming."""

from __future__ import annotations

import logging
import time
import threading
from typing import Callable

import zmq

logger = logging.getLogger(__name__)


class ZMQPublisher:
    """ZMQ PUB socket that publishes serialised sensor readings.

    Args:
        address: ZMQ bind address, e.g. ``"tcp://0.0.0.0:5555"``.
        topic: Topic prefix prepended to each message.
    """

    def __init__(self, address: str = "tcp://0.0.0.0:5555", topic: str = "sensors") -> None:
        self._address = address
        self._topic = topic
        self._context: zmq.Context | None = None
        self._socket: zmq.Socket | None = None

    def start(self) -> None:
        """Create context and bind the PUB socket."""
        self._context = zmq.Context()
        self._socket = self._context.socket(zmq.PUB)
        self._socket.bind(self._address)
        logger.info("ZMQPublisher bound to %s (topic=%s)", self._address, self._topic)

    def publish(self, message: str) -> None:
        """Publish a message string prefixed with the topic.

        Args:
            message: UTF-8 serialised sensor reading (JSON string).
        """
        if self._socket is None:
            raise RuntimeError("ZMQPublisher not started. Call start() first.")
        full_msg = f"{self._topic} {message}"
        self._socket.send_string(full_msg)

    def stop(self) -> None:
        """Close the socket and terminate the ZMQ context."""
        if self._socket is not None:
            self._socket.close()
            self._socket = None
        if self._context is not None:
            self._context.term()
            self._context = None
        logger.info("ZMQPublisher stopped.")


class ZMQSubscriber:
    """ZMQ SUB socket that receives sensor readings in a background thread.

    Args:
        address: ZMQ connect address, e.g. ``"tcp://raspberrypi.local:5555"``.
        topic: Topic filter (subscribe to messages with this prefix).
        callback: Called with each received message string (topic stripped).
    """

    def __init__(
        self,
        address: str = "tcp://localhost:5555",
        topic: str = "sensors",
        callback: Callable[[str], None] | None = None,
    ) -> None:
        self._address = address
        self._topic = topic
        self._callback = callback
        self._context: zmq.Context | None = None
        self._socket: zmq.Socket | None = None
        self._thread: threading.Thread | None = None
        self._running = False

    def start(self) -> None:
        """Connect to the publisher and start the receiving thread."""
        self._context = zmq.Context()
        self._socket = self._context.socket(zmq.SUB)
        self._socket.connect(self._address)
        self._socket.setsockopt_string(zmq.SUBSCRIBE, self._topic)
        self._running = True
        self._thread = threading.Thread(target=self._receive_loop, daemon=True)
        self._thread.start()
        logger.info("ZMQSubscriber connected to %s (topic=%s)", self._address, self._topic)

    def stop(self) -> None:
        """Stop the receiving thread and clean up."""
        self._running = False
        if self._socket is not None:
            self._socket.close()
            self._socket = None
        if self._context is not None:
            self._context.term()
            self._context = None
        if self._thread is not None:
            self._thread.join(timeout=2)
        logger.info("ZMQSubscriber stopped.")

    def _receive_loop(self) -> None:
        assert self._socket is not None
        while self._running:
            try:
                msg = self._socket.recv_string(flags=zmq.NOBLOCK)
                # Strip topic prefix
                body = msg[len(self._topic):].lstrip()
                if self._callback:
                    self._callback(body)
            except zmq.Again:
                time.sleep(0.005)
                pass
            except zmq.ZMQError:
                break
