"""Testes do gravador local do Raspberry Pi e da união host + pendrive.

Cobrem os dois requisitos de operação de uma campanha de 24 h:

* a gravação no Pi precisa **retomar de onde parou** (acrescentar, nunca
  truncar), mesmo após reinício do servidor;
* a união precisa **remover duplicatas** entre host e pendrive e mostrar em
  quais intervalos só uma das fontes registrou dados.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

from ArduinoSensorsStream.raspberry.payload import local_recorder as lr_module  # noqa: E402
from ArduinoSensorsStream.raspberry.payload.aggregate import aggregate_samples  # noqa: E402
from ArduinoSensorsStream.raspberry.payload.local_recorder import (  # noqa: E402
    LocalRecorder,
    _is_same_filesystem,
)

import merge_days  # noqa: E402


def payload(timestamp: float, current: float = 0.087) -> str:
    return json.dumps({
        "sensor": "INA_CASE",
        "timestamp": timestamp,
        "dht11": {"t_c": 24.0, "rh": 45.0},
        "ina3221": {"channel_1": {"bus_voltage_v": 5.0, "current_a": current}},
    })


def day_files(base: Path) -> list[Path]:
    return sorted(base.glob("*/stream.jsonl"))


def read_lines(path: Path) -> list[str]:
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


# ---------------------------------------------------------------------
#  Gravador local do Raspberry Pi
# ---------------------------------------------------------------------


class TestLocalRecorder:
    def test_health_snapshot_reports_active_destination_and_write_count(self, tmp_path: Path) -> None:
        recorder = LocalRecorder({
            "enabled": True,
            "path": str(tmp_path / "pendrive"),
        })
        recorder.start()

        assert recorder.health_snapshot()["status"] == "starting"
        recorder.write(json.dumps({"timestamp": 1.0, "sensor": "INA_CASE"}))
        health = recorder.health_snapshot()

        assert health["enabled"] is True
        assert health["file_open"] is True
        assert health["destination_kind"] == "pendrive"
        assert health["samples_written"] == 1
        assert health["write_errors"] == 0
        recorder.stop()

    def test_disabled_does_nothing(self, tmp_path: Path) -> None:
        recorder = LocalRecorder({"enabled": False, "path": str(tmp_path / "p")})
        recorder.start()
        recorder.write(payload(1000.0))
        recorder.stop()

        assert recorder.enabled is False
        assert day_files(tmp_path / "p") == []

    def test_writes_ndjson_and_meta(self, tmp_path: Path) -> None:
        base = tmp_path / "pendrive"
        recorder = LocalRecorder({"enabled": True, "path": str(base)})
        recorder.start()
        for index in range(5):
            recorder.write(payload(1000.0 + index))
        status = recorder.status()
        recorder.stop()

        files = day_files(base)
        assert len(files) == 1
        assert len(read_lines(files[0])) == 5
        assert status["samples"] == 5
        assert status["destination_kind"] == "pendrive"

        meta = json.loads((files[0].parent / "meta.json").read_text(encoding="utf-8"))
        assert meta["role"] == "raspberry"
        assert meta["day_samples"] == 5
        # O carimbo do Pi e acrescentado para permitir comparar com o host.
        assert "received_at_pi" in json.loads(read_lines(files[0])[0])

    def test_resumes_from_where_it_stopped(self, tmp_path: Path) -> None:
        """Requisito central: reiniciar acrescenta, nao sobrescreve."""
        base = tmp_path / "pendrive"
        config = {"enabled": True, "path": str(base)}

        first = LocalRecorder(config)
        first.start()
        for index in range(5):
            first.write(payload(1000.0 + index))
        first.stop()
        assert len(read_lines(day_files(base)[0])) == 5

        second = LocalRecorder(config)
        second.start()
        for index in range(5, 9):
            second.write(payload(1000.0 + index))
        status = second.status()
        second.stop()

        lines = read_lines(day_files(base)[0])
        assert len(lines) == 9, "o arquivo foi truncado em vez de continuar a serie"
        assert status["resumed_samples"] == 5
        assert status["sessions"] == 1

        # Os dados antigos continuam intactos e na ordem certa.
        stamps = [json.loads(line)["timestamp"] for line in lines]
        assert stamps == [1000.0 + index for index in range(9)]

    def test_second_session_does_not_duplicate_meta(self, tmp_path: Path) -> None:
        base = tmp_path / "pendrive"
        config = {"enabled": True, "path": str(base)}
        for _ in range(2):
            recorder = LocalRecorder(config)
            recorder.start()
            recorder.write(payload(2000.0))
            recorder.stop()

        files = day_files(base)
        assert len(files) == 1
        meta = json.loads((files[0].parent / "meta.json").read_text(encoding="utf-8"))
        assert meta["day_resumed_samples"] in (0, 1)

    def test_falls_back_when_pendrive_unavailable(self, tmp_path: Path) -> None:
        # Um arquivo no lugar do diretorio faz o mkdir falhar de forma portavel.
        blocker = tmp_path / "nao_e_diretorio"
        blocker.write_text("x", encoding="utf-8")
        fallback = tmp_path / "local"

        recorder = LocalRecorder({
            "enabled": True,
            "path": str(blocker),
            "fallback_path": str(fallback),
        })
        recorder.start()
        recorder.write(payload(3000.0))
        status = recorder.status()
        recorder.stop()

        assert status["destination_kind"] == "fallback"
        assert len(day_files(fallback)) == 1

    def test_disables_itself_when_no_destination(self, tmp_path: Path) -> None:
        recorder = LocalRecorder({
            "enabled": True,
            "path": str(tmp_path / "nao_e_diretorio_arquivo"),
            "fallback_path": "",
        })
        (tmp_path / "nao_e_diretorio_arquivo").write_text("x", encoding="utf-8")
        recorder.start()

        assert recorder.enabled is False
        recorder.write(payload(4000.0))  # nao deve levantar

    def test_invalid_json_is_counted_not_raised(self, tmp_path: Path) -> None:
        base = tmp_path / "pendrive"
        recorder = LocalRecorder({"enabled": True, "path": str(base)})
        recorder.start()
        recorder.write("{ isto nao e json }")
        recorder.write("[1, 2, 3]")
        recorder.write(payload(5000.0))
        status = recorder.status()
        recorder.stop()

        assert status["invalid"] == 2
        assert status["samples"] == 1

    def test_low_disk_space_suspends_writing(self, tmp_path: Path) -> None:
        base = tmp_path / "pendrive"
        recorder = LocalRecorder({
            "enabled": True,
            "path": str(base),
            "min_free_mb": 1.0e9,  # nenhum disco tem 1 PB livre
        })
        recorder.start()
        recorder.write(payload(6000.0))
        status = recorder.status()
        recorder.stop()

        assert status["samples"] == 0
        assert status["stopped_reason"] is not None

    def test_write_never_raises_after_stop(self, tmp_path: Path) -> None:
        recorder = LocalRecorder({"enabled": True, "path": str(tmp_path / "p")})
        recorder.start()
        recorder.stop()
        recorder.write(payload(7000.0))  # nao deve levantar


# ---------------------------------------------------------------------
class TestPendriveDetection:
    """Um diretorio comum aceita escrita: sem verificacao, a redundancia e falsa.

    ``mkdir -p`` cria ``/media/uirapuru/LNA_PENDRIVE`` mesmo sem pendrive nenhum,
    e ``os.access(..., W_OK)`` responde que sim. O servidor entao gravava no
    cartao SD **achando** estar gravando no dispositivo externo.
    """

    def test_same_filesystem_is_detected(self, tmp_path: Path) -> None:
        assert _is_same_filesystem(tmp_path, tmp_path) is True
        assert _is_same_filesystem(tmp_path, tmp_path.parent) is True

    def test_missing_path_is_not_reported_as_same_filesystem(self, tmp_path: Path) -> None:
        assert _is_same_filesystem(tmp_path / "nao-existe", tmp_path) is False

    def test_warns_when_the_destination_is_not_a_mount(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setattr(lr_module, "_is_same_filesystem", lambda *_args: True)
        with caplog.at_level(logging.WARNING):
            LocalRecorder._warn_if_not_a_mount(tmp_path)
        assert "NAO esta montado" in caplog.text
        assert "cartao SD" in caplog.text

    def test_stays_silent_when_the_destination_is_a_real_mount(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setattr(lr_module, "_is_same_filesystem", lambda *_args: False)
        with caplog.at_level(logging.WARNING):
            LocalRecorder._warn_if_not_a_mount(tmp_path)
        assert caplog.text == ""

    def test_resolve_base_prefers_the_primary_destination(self, tmp_path: Path) -> None:
        recorder = LocalRecorder(
            {
                "enabled": True,
                "path": str(tmp_path / "pendrive"),
                "fallback_path": str(tmp_path / "local"),
            }
        )
        base, kind = recorder._resolve_base()
        assert kind == "pendrive"
        assert base == tmp_path / "pendrive"

    def test_resolve_base_falls_back_when_the_primary_cannot_be_created(
        self, tmp_path: Path
    ) -> None:
        blocker = tmp_path / "pendrive"
        blocker.write_text("nao sou um diretorio", encoding="utf-8")
        recorder = LocalRecorder(
            {
                "enabled": True,
                "path": str(blocker),
                "fallback_path": str(tmp_path / "local"),
            }
        )
        base, kind = recorder._resolve_base()
        assert kind == "fallback"
        assert base == tmp_path / "local"


# ---------------------------------------------------------------------
#  Agregacao de janela (decimacao com resumo)
# ---------------------------------------------------------------------


def sample(timestamp: float, t_c: float, current: float) -> dict:
    return {
        "sensor": "INA_CASE",
        "timestamp": timestamp,
        "dht11": {"t_c": t_c, "rh": 45.0},
        "ina3221": {
            "i2c_address": "0x40",
            "channel_1": {"bus_voltage_v": 5.0, "current_a": current},
        },
    }


class TestAggregate:
    def test_empty_window(self) -> None:
        assert aggregate_samples([]) == {}

    def test_single_sample_is_annotated_not_altered(self) -> None:
        result = aggregate_samples([sample(1000.0, 24.0, 0.087)])
        assert result["dht11"]["t_c"] == 24.0
        assert result["window_samples"] == 1
        assert result["window_seconds"] == 0.0

    def test_average_min_and_max_per_quantity(self) -> None:
        window = [
            sample(1000.0, 24.0, 0.080),
            sample(1010.0, 25.0, 0.100),
            sample(1020.0, 26.0, 0.090),
        ]
        result = aggregate_samples(window)

        assert result["dht11"]["t_c"] == pytest.approx(25.0)      # media
        assert result["dht11"]["t_c_min"] == 24.0
        assert result["dht11"]["t_c_max"] == 26.0
        channel = result["ina3221"]["channel_1"]
        assert channel["current_a"] == pytest.approx(0.090)        # media
        assert channel["current_a_min"] == pytest.approx(0.080)
        assert channel["current_a_max"] == pytest.approx(0.100)
        # A tensao e constante: min e max iguais, sem problema.
        assert channel["bus_voltage_v"] == pytest.approx(5.0)

    def test_timestamp_is_the_window_centre(self) -> None:
        window = [sample(1000.0, 24.0, 0.08), sample(1200.0, 24.0, 0.08)]
        result = aggregate_samples(window)
        assert result["timestamp"] == pytest.approx(1100.0)
        assert result["window_seconds"] == pytest.approx(200.0)
        assert "timestamp_min" not in result

    def test_short_transient_survives_in_min_and_max(self) -> None:
        """Uma saturacao de poucos segundos nao pode sumir na media."""
        window = [sample(1000.0 + 10 * index, 24.0, 0.087) for index in range(10)]
        window[3] = sample(1030.0, 24.0, 0.200)   # pico isolado
        result = aggregate_samples(window)

        channel = result["ina3221"]["channel_1"]
        assert channel["current_a"] == pytest.approx(0.0983, abs=1e-3)
        assert channel["current_a_max"] == pytest.approx(0.200)

    def test_counts_missing_samples_in_window(self) -> None:
        window = [
            sample(1000.0, 24.0, 0.087),
            {"sensor": "INA_CASE", "timestamp": 1010.0,
             "dht11": {"t_c": None, "rh": None},
             "ina3221": {"channel_1": {"bus_voltage_v": 5.0, "current_a": None}}},
            sample(1020.0, 24.0, 0.087),
        ]
        result = aggregate_samples(window)

        assert result["dht11"]["t_c_missing"] == 1
        assert result["ina3221"]["channel_1"]["current_a_missing"] == 1
        # A media considera apenas as amostras validas.
        assert result["dht11"]["t_c"] == pytest.approx(24.0)

    def test_fully_missing_window_stays_null(self) -> None:
        window = [
            {"timestamp": 1000.0, "dht11": {"t_c": None}},
            {"timestamp": 1010.0, "dht11": {"t_c": None}},
        ]
        result = aggregate_samples(window)
        assert result["dht11"]["t_c"] is None

    def test_non_numeric_fields_keep_last_value(self) -> None:
        result = aggregate_samples([
            sample(1000.0, 24.0, 0.08),
            sample(1010.0, 24.0, 0.08),
        ])
        assert result["sensor"] == "INA_CASE"
        assert result["ina3221"]["i2c_address"] == "0x40"


# ---------------------------------------------------------------------
#  Uniao host + pendrive
# ---------------------------------------------------------------------


def write_day(root: Path, day: str, records: list[dict]) -> None:
    folder = root / day
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "stream.jsonl").open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record) + "\n")


def series(start: float, count: int, step: float = 1.0) -> list[dict]:
    return [{"timestamp": start + index * step, "v": index} for index in range(count)]


class TestMergeDays:
    def test_deduplicates_identical_series(self, tmp_path: Path) -> None:
        host = tmp_path / "host"
        pendrive = tmp_path / "pendrive"
        records = series(1000.0, 10)
        write_day(host, "2026-10-12", records)
        write_day(pendrive, "2026-10-12", records)

        sources = merge_days.load_sources([f"host={host}", f"pendrive={pendrive}"])
        merged = merge_days.merge_sources(sources)

        assert len(merged) == 10
        assert sources[0].unique == 10 and sources[0].duplicate == 0
        assert sources[1].unique == 0 and sources[1].duplicate == 10

    def test_flags_interval_covered_by_one_source_only(self, tmp_path: Path) -> None:
        """Cenario real: o host cai e o pendrive cobre o buraco."""
        host = tmp_path / "host"
        pendrive = tmp_path / "pendrive"
        full = series(1000.0, 1200)
        # O host perde de 1300 a 1899 (600 s).
        partial = [record for record in full
                   if not (1300.0 <= record["timestamp"] < 1900.0)]
        write_day(host, "2026-10-12", partial)
        write_day(pendrive, "2026-10-12", full)

        sources = merge_days.load_sources([f"host={host}", f"pendrive={pendrive}"])
        merged = merge_days.merge_sources(sources)
        runs = merge_days.runs_by_source(merged, len(sources))

        assert len(merged) == 1200, "a uniao deve reconstruir a serie completa"
        exclusive = [run for run in runs
                     if len(run.labels) < len(sources) and run.duration >= 30.0]
        assert len(exclusive) == 1
        assert exclusive[0].labels == ("pendrive",)
        assert exclusive[0].duration == pytest.approx(599.0, abs=2.0)
        assert not merge_days.find_gaps(merged), "nao ha lacuna real aqui"

    def test_finds_real_gaps_present_in_every_source(self, tmp_path: Path) -> None:
        host = tmp_path / "host"
        pendrive = tmp_path / "pendrive"
        records = series(1000.0, 300) + series(1900.0, 300)
        write_day(host, "2026-10-12", records)
        write_day(pendrive, "2026-10-12", records)

        sources = merge_days.load_sources([f"host={host}", f"pendrive={pendrive}"])
        merged = merge_days.merge_sources(sources)
        gaps = merge_days.find_gaps(merged)

        assert len(gaps) == 1
        assert gaps[0][1] - gaps[0][0] == pytest.approx(600.0, abs=1.0)

    def test_report_mentions_the_covering_source(self, tmp_path: Path) -> None:
        host = tmp_path / "host"
        pendrive = tmp_path / "pendrive"
        full = series(1000.0, 1200)
        write_day(host, "2026-10-12", [r for r in full
                                       if not (1300.0 <= r["timestamp"] < 1900.0)])
        write_day(pendrive, "2026-10-12", full)

        sources = merge_days.load_sources([f"host={host}", f"pendrive={pendrive}"])
        merged = merge_days.merge_sources(sources)
        runs = merge_days.runs_by_source(merged, len(sources))
        gaps = merge_days.find_gaps(merged)
        report = merge_days.build_report(sources, merged, runs, gaps, {"2026-10-12": 1200})

        assert "pendrive" in report
        assert "Amostras exclusivas" in report
        assert "Lacunas reais" in report

    def test_writes_merged_day_file(self, tmp_path: Path) -> None:
        host = tmp_path / "host"
        pendrive = tmp_path / "pendrive"
        full = series(1000.0, 100)
        write_day(host, "2026-10-12", [r for r in full if r["timestamp"] < 1050.0])
        write_day(pendrive, "2026-10-12", full)

        sources = merge_days.load_sources([f"host={host}", f"pendrive={pendrive}"])
        merged = merge_days.merge_sources(sources)
        counts = merge_days.write_merged(merged, tmp_path / "unificado")

        assert sum(counts.values()) == 100
        # O dia e derivado no fuso local, como no restante do sistema.
        expected_day = datetime.fromtimestamp(1000.0).strftime("%Y-%m-%d")
        written = tmp_path / "unificado" / expected_day / "stream.jsonl"
        assert written.exists()
        assert len(read_lines(written)) == 100
