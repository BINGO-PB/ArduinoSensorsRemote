"""Tests for TCP streaming."""

from __future__ import annotations

import json
import time
import threading

from ArduinoSensorsStream.streaming.tcp_stream import TCPPublisher, TCPReceiver, _parse_address


class TestParseAddress:
    def test_tcp_prefix(self):
        host, port = _parse_address("tcp://0.0.0.0:5556")
        assert host == "0.0.0.0"
        assert port == 5556

    def test_no_prefix(self):
        host, port = _parse_address("192.168.1.1:6000")
        assert host == "192.168.1.1"
        assert port == 6000


class TestTCPPublisherReceiver:
    def test_roundtrip(self):
        """Publisher sends a message; receiver callback receives it."""
        received: list[str] = []
        event = threading.Event()

        def on_message(msg: str) -> None:
            received.append(msg)
            event.set()

        pub = TCPPublisher("tcp://0.0.0.0:15556")
        pub.start()
        time.sleep(0.1)  # Let server socket bind

        recv = TCPReceiver("tcp://localhost:15556", callback=on_message)
        recv.start()
        time.sleep(0.1)  # Allow connection to establish

        payload = json.dumps({"sensor": "DHT11", "temperature_c": 25.0})
        pub.publish(payload)

        event.wait(timeout=2.0)
        recv.stop()
        pub.stop()

        assert len(received) == 1
        assert json.loads(received[0])["temperature_c"] == 25.0

    def test_multiple_messages(self):
        received: list[str] = []
        event = threading.Event()

        def on_message(msg: str) -> None:
            received.append(msg)
            if len(received) >= 3:
                event.set()

        pub = TCPPublisher("tcp://0.0.0.0:15557")
        pub.start()
        time.sleep(0.1)

        recv = TCPReceiver("tcp://localhost:15557", callback=on_message)
        recv.start()
        time.sleep(0.1)

        for i in range(3):
            pub.publish(json.dumps({"index": i}))
            time.sleep(0.05)

        event.wait(timeout=3.0)
        recv.stop()
        pub.stop()

        assert len(received) == 3

    def test_stop_idempotent(self):
        pub = TCPPublisher("tcp://0.0.0.0:15558")
        pub.start()
        pub.stop()
        pub.stop()  # Should not raise


def _wait_for(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


class TestTCPReceiverReconnect:
    def test_start_does_not_fail_when_publisher_is_not_up_yet(self):
        received: list[str] = []
        recv = TCPReceiver(
            "tcp://127.0.0.1:15559",
            callback=received.append,
            reconnect_initial_s=0.05,
            reconnect_max_s=0.1,
        )
        recv.start()  # connection refused: must not raise

        pub = TCPPublisher("tcp://127.0.0.1:15559")
        pub.start()
        try:
            def delivered() -> bool:
                pub.publish(json.dumps({"index": 1}))
                return bool(received)

            assert _wait_for(delivered)
        finally:
            recv.stop()
            pub.stop()

    def test_reconnects_after_the_publisher_restarts(self):
        received: list[str] = []
        pub = TCPPublisher("tcp://127.0.0.1:15560")
        pub.start()
        recv = TCPReceiver(
            "tcp://127.0.0.1:15560",
            callback=received.append,
            reconnect_initial_s=0.05,
            reconnect_max_s=0.1,
        )
        recv.start()
        try:
            assert _wait_for(lambda: pub.health_snapshot()["connected_clients"] == 1)
            pub.publish(json.dumps({"phase": "before"}))
            assert _wait_for(lambda: len(received) == 1)

            pub.stop()
            pub = TCPPublisher("tcp://127.0.0.1:15560")
            pub.start()

            def delivered_after_restart() -> bool:
                pub.publish(json.dumps({"phase": "after"}))
                return any('"after"' in message for message in received)

            assert _wait_for(delivered_after_restart)
        finally:
            recv.stop()
            pub.stop()

    def test_idle_connection_is_dropped_and_reestablished(self):
        pub = TCPPublisher("tcp://127.0.0.1:15561")
        pub.start()
        recv = TCPReceiver(
            "tcp://127.0.0.1:15561",
            callback=lambda _message: None,
            reconnect_initial_s=0.05,
            reconnect_max_s=0.1,
            idle_timeout_s=0.2,
        )
        recv.start()
        try:
            # Sem dados, o receptor derruba a conexao ociosa e abre outra; o
            # publicador (que so descarta clientes ao enviar) passa a ver 2.
            assert _wait_for(lambda: pub.health_snapshot()["connected_clients"] >= 2)
        finally:
            recv.stop()
            pub.stop()

    def test_stop_while_disconnected_returns_promptly(self):
        recv = TCPReceiver(
            "tcp://127.0.0.1:15562",
            callback=lambda _message: None,
            reconnect_initial_s=5.0,
        )
        recv.start()
        started = time.monotonic()
        recv.stop()
        assert time.monotonic() - started < 1.5

    def test_callback_error_does_not_kill_the_receiver(self):
        received: list[str] = []

        def callback(message: str) -> None:
            received.append(message)
            if len(received) == 1:
                raise RuntimeError("boom")

        pub = TCPPublisher("tcp://127.0.0.1:15563")
        pub.start()
        recv = TCPReceiver("tcp://127.0.0.1:15563", callback=callback)
        recv.start()
        try:
            assert _wait_for(lambda: pub.health_snapshot()["connected_clients"] == 1)
            pub.publish(json.dumps({"n": 1}))
            pub.publish(json.dumps({"n": 2}))
            assert _wait_for(lambda: len(received) == 2)
        finally:
            recv.stop()
            pub.stop()
