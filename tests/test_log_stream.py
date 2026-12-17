"""Testes do gravador do host (``tools/log_stream.py``).

O caso central aqui e o limite de **inatividade**. Ele precisa ser maior que a
cadencia de publicacao do Raspberry Pi: com uma leitura por minuto, o host nao
deve tratar a pausa entre duas leituras como queda do publicador.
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

import log_stream


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def slow_publisher(port: int, count: int, spacing: float) -> threading.Thread:
    """Publicador que aceita reconexoes e envia `count` mensagens espacadas."""

    def serve() -> None:
        server = socket.socket()
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", port))
        server.listen(5)
        server.settimeout(0.2)
        sent = 0
        deadline = time.time() + 25.0
        try:
            while sent < count and time.time() < deadline:
                try:
                    connection, _ = server.accept()
                except TimeoutError:
                    continue
                with connection:
                    while sent < count:
                        payload = json.dumps(
                            {"sensor": "INA_CASE", "timestamp": time.time()}
                        )
                        try:
                            connection.sendall(payload.encode() + b"\n")
                        except OSError:
                            break  # o gravador reconectou; volta a aceitar
                        sent += 1
                        time.sleep(spacing)
        finally:
            server.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return thread


def run_recorder(tmp_path: Path, port: int, *, idle_timeout: float, seconds: float):
    log = log_stream.DailyNDJSONLogger(tmp_path / "data")
    recorder = log_stream.StreamRecorder(
        "127.0.0.1",
        port,
        log,
        connect_timeout=2.0,
        read_timeout=0.2,
        idle_timeout=idle_timeout,
        backoff_initial=0.2,
        backoff_max=0.5,
    )
    recorder.set_duration(seconds)
    recorder.run()
    log.maybe_flush(0.0, force=True)
    log.write_meta(
        {
            "host": "127.0.0.1",
            "port": port,
            "sessions": recorder.sessions,
            "reconnects": recorder.reconnects,
        }
    )
    log.close()
    return recorder, log


def gaps_of(day_dir: Path) -> list[dict]:
    meta = json.loads((day_dir / "meta.json").read_text(encoding="utf-8"))
    return meta.get("gaps", [])


def samples_of(day_dir: Path) -> int:
    return json.loads((day_dir / "meta.json").read_text(encoding="utf-8"))["samples"]


# ---------------------------------------------------------------------
#  Logica do limite de inatividade
# ---------------------------------------------------------------------


class TestIdleTimeout:
    def test_unknown_cadence_uses_generous_default(self) -> None:
        assert (
            log_stream.next_idle_timeout((), None) == log_stream._IDLE_TIMEOUT_INITIAL
        )

    def test_explicit_value_wins(self) -> None:
        assert log_stream.next_idle_timeout([300.0, 300.0], 45.0) == 45.0

    def test_one_minute_cadence_needs_a_long_timeout(self) -> None:
        """O host tolera o intervalo de um minuto entre leituras."""
        timeout = log_stream.next_idle_timeout([60.0], None)
        assert timeout > 60.0
        assert timeout == pytest.approx(360.0)

    def test_fast_cadence_uses_the_floor(self) -> None:
        assert log_stream.next_idle_timeout([1.0], None) == log_stream._IDLE_TIMEOUT_MIN

    def test_heartbeat_cadence_lands_on_twenty_seconds(self) -> None:
        """Com heartbeat de 3 s, a queda e detectada em 20 s (nao em 1800 s)."""
        assert log_stream.next_idle_timeout([3.0, 3.0, 3.05], None) == pytest.approx(
            20.0
        )

    def test_uses_the_median_so_a_single_outlier_does_not_dominate(self) -> None:
        assert log_stream.next_idle_timeout([60.0, 60.0, 180.0], None) == pytest.approx(
            360.0
        )

    def test_reads_cadence_from_settings_toml(self, tmp_path: Path) -> None:
        (tmp_path / "settings.toml").write_text(
            "[storage]\ninterval_s = 60\naggregate = false\n", encoding="utf-8"
        )
        assert log_stream.configured_cadence(tmp_path) == pytest.approx(60.0)

    def test_zero_cadence_means_no_decimation(self, tmp_path: Path) -> None:
        (tmp_path / "settings.toml").write_text(
            "[storage]\ninterval_s = 0\n", encoding="utf-8"
        )
        assert log_stream.configured_cadence(tmp_path) is None

    def test_missing_settings_returns_none(self, tmp_path: Path) -> None:
        assert log_stream.configured_cadence(tmp_path) is None

    def test_reads_heartbeat_interval_from_settings_toml(self, tmp_path: Path) -> None:
        (tmp_path / "settings.toml").write_text(
            "[streaming]\nheartbeat_interval_s = 3.0\n", encoding="utf-8"
        )
        assert log_stream.configured_heartbeat(tmp_path) == pytest.approx(3.0)

    def test_heartbeat_disabled_returns_none(self, tmp_path: Path) -> None:
        (tmp_path / "settings.toml").write_text(
            "[streaming]\nheartbeat_interval_s = 0\n", encoding="utf-8"
        )
        assert log_stream.configured_heartbeat(tmp_path) is None


class TestCampaignConfig:
    def test_reads_duration_from_settings_toml(self, tmp_path: Path) -> None:
        (tmp_path / "settings.toml").write_text(
            "[campaign]\nduration_hours = 2.0\n", encoding="utf-8"
        )
        assert log_stream.configured_duration_hours(tmp_path) == pytest.approx(2.0)

    def test_zero_duration_means_no_limit(self, tmp_path: Path) -> None:
        (tmp_path / "settings.toml").write_text(
            "[campaign]\nduration_hours = 0\n", encoding="utf-8"
        )
        assert log_stream.configured_duration_hours(tmp_path) == pytest.approx(0.0)

    def test_missing_campaign_returns_none(self, tmp_path: Path) -> None:
        assert log_stream.configured_duration_hours(tmp_path) is None


# ---------------------------------------------------------------------
#  Comportamento fim a fim
# ---------------------------------------------------------------------


class TestRecorderIdleBehaviour:
    def test_short_timeout_causes_reconnect_loop(self, tmp_path: Path) -> None:
        """Reproduz o sintoma relatado: limite curto + publicacao espacada."""
        port = free_port()
        slow_publisher(port, count=8, spacing=0.8)

        recorder, log = run_recorder(tmp_path, port, idle_timeout=0.3, seconds=2.2)

        day_dir = next(log.base_dir.glob("*"))
        assert recorder.sessions > 1, "deveria ter reconectado varias vezes"
        assert gaps_of(day_dir), "deveria ter registrado lacunas falsas"

    def test_adequate_timeout_does_not_reconnect(self, tmp_path: Path) -> None:
        """Com limite adequado a cadencia, a sessao permanece unica e sem lacunas."""
        port = free_port()
        slow_publisher(port, count=8, spacing=0.8)

        recorder, log = run_recorder(tmp_path, port, idle_timeout=10.0, seconds=2.2)

        day_dir = next(log.base_dir.glob("*"))
        assert recorder.sessions == 1
        assert gaps_of(day_dir) == []
        assert samples_of(day_dir) >= 2


# ---------------------------------------------------------------------
#  Heartbeat: sinal de vida fora do dataset
# ---------------------------------------------------------------------


class TestHeartbeatRouting:
    def test_heartbeat_goes_to_status_file_not_stream(self, tmp_path: Path) -> None:
        log = log_stream.DailyNDJSONLogger(tmp_path / "data")
        received_at = time.time()
        line = json.dumps(
            {"type": "heartbeat", "sensor": "HEARTBEAT", "timestamp": received_at}
        )

        assert log.write(line, received_at) is True
        log.maybe_flush(0.0, force=True)
        log.write_meta()
        log.close()

        day_dir = next(log.base_dir.glob("*"))
        status = (day_dir / "status.jsonl").read_text(encoding="utf-8").strip()
        assert json.loads(status)["type"] == "heartbeat"
        assert (day_dir / "stream.jsonl").read_text(encoding="utf-8").strip() == ""

        meta = json.loads((day_dir / "meta.json").read_text(encoding="utf-8"))
        assert meta["samples"] == 0
        assert meta["status_messages"] == 1


class TestMetaWithoutSamples:
    def test_meta_is_written_even_when_the_day_never_opened(
        self, tmp_path: Path
    ) -> None:
        """Sessao sem nenhuma leitura: o dia so existe via ``register_gap``.

        Antes, ``write_meta`` estourava ``FileNotFoundError`` ao encerrar uma
        campanha que passou o tempo todo sem conectar (visto em 2026-11-04).
        """
        log = log_stream.DailyNDJSONLogger(tmp_path / "data")
        started = time.time()
        log.register_gap(started, started + 60.0, "connection refused")

        written = log.write_meta({"sessions": 0, "reconnects": 6})
        log.close()

        assert len(written) == 1
        meta = json.loads(written[0].read_text(encoding="utf-8"))
        assert meta["samples"] == 0
        assert len(meta["gaps"]) == 1
        assert meta["sessions"] == 0
