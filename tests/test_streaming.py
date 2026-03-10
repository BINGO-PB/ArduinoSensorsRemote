"""Tests for TCP and ZMQ streaming."""

from __future__ import annotations

import json
import socket
import time
import threading

import pytest

from ArduinoSensorsStream.streaming.tcp_stream import TCPPublisher, TCPReceiver, _parse_address
from ArduinoSensorsStream.streaming.zmq_stream import ZMQPublisher, ZMQSubscriber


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


class TestZMQStreaming:
    def test_roundtrip(self):
        """ZMQ publisher sends; subscriber receives."""
        received: list[str] = []
        event = threading.Event()

        def on_message(msg: str) -> None:
            received.append(msg)
            event.set()

        pub = ZMQPublisher(address="tcp://0.0.0.0:15559", topic="test")
        pub.start()
        time.sleep(0.1)

        sub = ZMQSubscriber(
            address="tcp://localhost:15559",
            topic="test",
            callback=on_message,
        )
        sub.start()
        time.sleep(0.2)  # ZMQ needs a moment for subscription to propagate

        payload = json.dumps({"sensor": "INA3221", "channel_1": {"bus_voltage_v": 5.0}})
        pub.publish(payload)

        event.wait(timeout=3.0)
        sub.stop()
        pub.stop()

        assert len(received) >= 1
        assert json.loads(received[0])["sensor"] == "INA3221"

    def test_publish_without_start_raises(self):
        pub = ZMQPublisher()
        with pytest.raises(RuntimeError, match="not started"):
            pub.publish("test")
