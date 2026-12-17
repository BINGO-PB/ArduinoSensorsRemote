"""Testes do requisito central da campanha: gravar em DOIS destinos ao mesmo tempo.

Os dois destinos são independentes:

* **Pendrive no Raspberry Pi** --- escrito pelo ``PayloadServer`` dentro do
  processo que roda no Pi;
* **Host** --- recebido por TCP pelo ``tools/log_stream.py``.

Este modulo verifica as duas garantias que fazem a redundancia valer:

1. varios consumidores no host podem receber o mesmo fluxo ao mesmo tempo
   (por exemplo ``log_stream.py`` e ``listen`` rodando juntos);
2. o Pi grava no pendrive **mesmo sem nenhum consumidor conectado** --- que e
   exatamente o cenario de "o host caiu".
"""

from __future__ import annotations

import json
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

from ArduinoSensorsStream.raspberry.payload.server import PayloadServer, _record_timestamp  # noqa: E402
from ArduinoSensorsStream.streaming.tcp_stream import (  # noqa: E402
    TCPPublisher,
    TCPReceiver,
)


def free_port() -> int:
    """Porta livre, para os testes nao colidirem entre si."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


class FakeSensor:
    """Sensor de teste: devolve sempre a mesma leitura valida."""

    SENSOR_MODEL = "FAKE"
    interval = 0.02

    def __init__(self) -> None:
        self.calls = 0

    def read(self) -> dict:
        self.calls += 1
        return {
            "sensor": "INA_CASE",
            "health": {
                "status": "ok",
                "board_power": {"status": "ok", "rail_5v_mv": 5000},
                "dht11": "ok",
                "ina3221": "ok",
            },
            "sample_sequence": self.calls,
            "uptime_ms": self.calls * 20,
            "dht11": {"t_c": 24.0, "rh": 45.0},
            "ina3221": {"channel_1": {"bus_voltage_v": 5.0, "current_a": 0.087}},
        }

    def health_snapshot(self) -> dict:
        return {
            "status": "ok",
            "valid_messages": self.calls,
            "invalid_lines": 0,
            "timeouts": 0,
        }

    def close(self) -> None:
        pass


# ---------------------------------------------------------------------
#  1. Varios consumidores no host, simultaneamente
# ---------------------------------------------------------------------


class TestMultipleHostConsumers:
    def test_two_receivers_get_the_same_stream(self) -> None:
        """log_stream.py e `listen` podem rodar juntos: ambos recebem tudo."""
        port = free_port()
        received: list[list[str]] = [[], []]
        done = [threading.Event(), threading.Event()]

        publisher = TCPPublisher(f"tcp://0.0.0.0:{port}")
        publisher.start()
        time.sleep(0.15)

        receivers = []
        for slot in range(2):
            def callback(message: str, slot: int = slot) -> None:
                received[slot].append(message)
                if len(received[slot]) >= 3:
                    done[slot].set()

            receiver = TCPReceiver(f"tcp://localhost:{port}", callback=callback)
            receiver.start()
            receivers.append(receiver)

        time.sleep(0.25)  # deixa as duas conexoes estabilizarem
        assert publisher.health_snapshot()["connected_clients"] == 2
        assert publisher.health_snapshot()["status"] == "ok"

        for index in range(3):
            publisher.publish(json.dumps({"index": index, "sensor": "INA_CASE"}))
            time.sleep(0.05)

        for event in done:
            assert event.wait(timeout=3.0), "um dos consumidores nao recebeu tudo"

        for receiver in receivers:
            receiver.stop()
        publisher.stop()

        assert len(received[0]) == 3
        assert len(received[1]) == 3
        # Os dois destinos veem exatamente as mesmas leituras.
        assert received[0] == received[1]
        assert publisher.health_snapshot()["messages_delivered"] == 6


# ---------------------------------------------------------------------
#  2. O Pi grava mesmo com o host fora
# ---------------------------------------------------------------------


def build_server(tmp_path: Path, port: int) -> PayloadServer:
    config = {
        "sensors": {"active": [], "drop_failed_sensors": False},
        "streaming": {
            "address": f"tcp://127.0.0.1:{port}",
            "store_interval_s": 0,
            "heartbeat_interval_s": 0,
        },
        "storage": {"interval_s": 1800, "aggregate": True},
        "recording": {"enabled": True, "path": str(tmp_path / "pendrive")},
        "metrics": {"port": 0},
    }
    return PayloadServer(config)


class TestRaspberryWritesWithoutHost:
    def test_pendrive_receives_readings_with_no_consumer_connected(self, tmp_path: Path) -> None:
        """Cenario 'host caiu': nenhum cliente TCP, e o pendrive continua enchendo."""
        port = free_port()
        server = build_server(tmp_path, port)
        sensor = FakeSensor()

        # Injeta o sensor de teste no lugar do leitor serial.
        server._init_sensors = lambda: None  # type: ignore[method-assign]
        server._sensors = [sensor]

        thread = threading.Thread(target=server.start, daemon=True)
        thread.start()

        deadline = time.time() + 5.0
        while sensor.calls < 5 and time.time() < deadline:
            time.sleep(0.05)

        server.stop()
        thread.join(timeout=5.0)

        assert sensor.calls >= 5, "o laco do servidor nao executou"

        files = sorted((tmp_path / "pendrive").glob("*/stream.jsonl"))
        assert len(files) == 1, "o Pi nao gravou no pendrive"

        lines = [line for line in files[0].read_text(encoding="utf-8").splitlines() if line.strip()]
        assert len(lines) >= 5
        assert json.loads(lines[0])["ina3221"]["channel_1"]["current_a"] == pytest.approx(0.087)

    def test_each_reading_is_forwarded_without_aggregation(self, tmp_path: Path) -> None:
        """Cada leitura vai ao pendrive sem esperar janela ou calcular media."""
        port = free_port()
        server = build_server(tmp_path, port)
        sensor = FakeSensor()
        server._init_sensors = lambda: None  # type: ignore[method-assign]
        server._sensors = [sensor]

        thread = threading.Thread(target=server.start, daemon=True)
        thread.start()

        deadline = time.time() + 5.0
        while sensor.calls < 40 and time.time() < deadline:
            time.sleep(0.05)

        server.stop()
        thread.join(timeout=5.0)

        files = sorted((tmp_path / "pendrive").glob("*/stream.jsonl"))
        assert len(files) == 1
        records = [json.loads(line)
                   for line in files[0].read_text(encoding="utf-8").splitlines() if line.strip()]

        assert records, "nenhuma leitura gravada"
        assert len(records) == sensor.calls, "alguma leitura foi agrupada ou descartada"
        assert all("window_samples" not in record for record in records)
        assert all("timestamp" in record for record in records)
        assert all(record["health"]["raspberry"]["status"] in {"ok", "partial", "warning"}
                   for record in records)
        assert all(record["health"]["arduino"]["status"] == "ok"
                   for record in records)
        assert all(record["health"]["arduino"]["serial"]["status"] == "ok"
                   for record in records)
        assert all(record["health"]["arduino"]["serial"]["valid_messages"] == index
                   for index, record in enumerate(records, start=1))
        assert all(record["health"]["arduino"]["sample_sequence"] == index
                   for index, record in enumerate(records, start=1))


# ---------------------------------------------------------------------
#  3. Heartbeat: sinal de vida publicado, mas fora do dataset
# ---------------------------------------------------------------------


class RecordingPublisher:
    def __init__(self) -> None:
        self.messages: list[str] = []

    def publish(self, message: str) -> None:
        self.messages.append(message)

    def health_snapshot(self) -> dict:
        return {"status": "ok", "connected_clients": 1}


class TestHeartbeat:
    def test_heartbeat_is_published_but_not_written_locally(self, tmp_path: Path) -> None:
        server = build_server(tmp_path, free_port())
        publisher = RecordingPublisher()
        server._publisher = publisher  # type: ignore[assignment]
        server._recorder.start()

        try:
            server._emit_heartbeat()
        finally:
            server._recorder.stop()

        assert len(publisher.messages) == 1
        heartbeat = json.loads(publisher.messages[0])
        assert heartbeat["type"] == "heartbeat"
        assert heartbeat["sensor"] == "HEARTBEAT"
        assert heartbeat["acquisition"]["status"] == "unknown"
        assert "recording" in heartbeat["health"]["raspberry"]

        assert not list((tmp_path / "pendrive").rglob("*.jsonl")), (
            "heartbeat nao pode virar amostra no pendrive"
        )

    def test_stall_threshold_is_configurable(self) -> None:
        """Com amostragem de 1 s, 20 leituras perdidas (20 s) ja e 'stalled'."""
        server = PayloadServer({
            "sensors": {"active": []},
            "streaming": {"heartbeat_interval_s": 3.0, "stall_after_s": 20.0},
        })
        assert server._stall_after_s == pytest.approx(20.0)


class TestCampaignDuration:
    def test_duration_is_read_from_config(self) -> None:
        server = PayloadServer({
            "sensors": {"active": []},
            "campaign": {"duration_hours": 2.0},
        })
        assert server._duration_s == pytest.approx(7200.0)
        assert server._deadline is None

    def test_zero_duration_means_no_limit(self) -> None:
        server = PayloadServer({
            "sensors": {"active": []},
            "campaign": {"duration_hours": 0},
        })
        assert server._duration_s is None

    def test_deadline_starts_at_first_reading(self, tmp_path: Path) -> None:
        server = PayloadServer({
            "sensors": {"active": [], "drop_failed_sensors": False},
            "streaming": {
                "address": f"tcp://127.0.0.1:{free_port()}",
                "heartbeat_interval_s": 0,
            },
            "recording": {"enabled": True, "path": str(tmp_path / "pendrive")},
            "campaign": {"duration_hours": 2.0},
        })
        server._publisher = RecordingPublisher()  # type: ignore[assignment]
        server._recorder.start()
        try:
            assert server._deadline is None
            server._emit({"sensor": "TEST"})
            assert server._deadline is not None
            assert server._deadline - server._last_reading_at == pytest.approx(7200.0)
            assert not server._campaign_expired()
        finally:
            server._recorder.stop()

    def test_server_stops_after_the_configured_duration(self, tmp_path: Path) -> None:
        """O laco encerra sozinho quando o prazo da campanha termina."""
        server = PayloadServer({
            "sensors": {"active": [], "drop_failed_sensors": False},
            "streaming": {
                "address": f"tcp://127.0.0.1:{free_port()}",
                "heartbeat_interval_s": 0,
            },
            "recording": {"enabled": True, "path": str(tmp_path / "pendrive")},
            "campaign": {"duration_hours": 0.0002},  # 0,72 s
        })
        sensor = FakeSensor()
        server._init_sensors = lambda: None  # type: ignore[method-assign]
        server._sensors = [sensor]

        thread = threading.Thread(target=server.start, daemon=True)
        thread.start()
        thread.join(timeout=5.0)

        assert not thread.is_alive(), "o servidor nao encerrou no prazo da campanha"
        assert server._deadline is not None
        assert not server._running


class TestWindowTimestamp:
    def test_window_is_centered(self) -> None:
        """Registro de janela representa a media no centro, nao no fim."""
        assert _record_timestamp({"window_seconds": 1800.0}, 1_000_000.0) == 999_100.0

    def test_raw_reading_keeps_reception_time(self) -> None:
        assert _record_timestamp({"sensor": "INA_CASE"}, 1_000_000.0) == 1_000_000.0

    def test_invalid_window_falls_back_to_reception_time(self) -> None:
        assert _record_timestamp({"window_seconds": 0}, 1_000_000.0) == 1_000_000.0


class TestBootLineIsNotASample:
    def test_boot_line_is_neither_recorded_nor_published(self, tmp_path: Path) -> None:
        class BootSensor(FakeSensor):
            def __init__(self) -> None:
                super().__init__()
                self.first = True

            def read(self) -> dict:
                if self.first:
                    self.first = False
                    return {"status": "boot", "sensor": "lna_case"}
                return super().read()

        port = free_port()
        server = build_server(tmp_path, port)
        sensor = BootSensor()
        server._init_sensors = lambda: None  # type: ignore[method-assign]
        server._sensors = [sensor]

        thread = threading.Thread(target=server.start, daemon=True)
        thread.start()

        deadline = time.time() + 5.0
        while sensor.calls < 4 and time.time() < deadline:
            time.sleep(0.05)

        server.stop()
        thread.join(timeout=5.0)

        files = sorted((tmp_path / "pendrive").glob("*/stream.jsonl"))
        records = [
            json.loads(line)
            for line in files[0].read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        assert records, "nenhuma leitura gravada"
        assert all(record.get("status") != "boot" for record in records)
        # ``calls`` conta so leituras reais (a linha de boot nao incrementa).
        assert len(records) == sensor.calls

