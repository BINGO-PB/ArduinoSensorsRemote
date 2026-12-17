"""Testes da agregacao em janelas feita no pos-processamento."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

import aggregate_day  # noqa: E402
import analyze_day  # noqa: E402


def sample(ts: float, t_c: float, current: float) -> dict:
    return {
        "sensor": "INA_CASE",
        "timestamp": ts,
        "received_at": ts + 1.0,
        "health": {"status": "ok"},
        "sample_sequence": 7,
        "uptime_ms": 1234,
        "dht11": {"t_c": t_c, "rh": 40.0},
        "ina3221": {
            "i2c_address": "0x40",
            "channel_1": {"current_a": current},
        },
    }


class TestAggregateWindows:
    def test_groups_samples_of_the_same_window(self) -> None:
        records = [sample(1_000_000.0, 24.0, 0.10), sample(1_000_030.0, 26.0, 0.30)]

        windows = aggregate_day.aggregate_windows(records, 1800.0)

        assert len(windows) == 1
        window = windows[0]
        assert window["window_samples"] == 2
        assert window["window_seconds"] == pytest.approx(30.0)
        assert window["dht11"]["t_c"] == pytest.approx(25.0)
        assert window["dht11"]["t_c_min"] == pytest.approx(24.0)
        assert window["dht11"]["t_c_max"] == pytest.approx(26.0)
        assert window["timestamp"] == pytest.approx(1_000_015.0)
        assert window["ina3221"]["i2c_address"] == "0x40"

    def test_diagnostic_fields_are_not_carried_into_the_window(self) -> None:
        windows = aggregate_day.aggregate_windows([sample(1_000_000.0, 25.0, 0.1)], 1800.0)

        for dropped in ("health", "received_at", "sample_sequence", "uptime_ms"):
            assert dropped not in windows[0]

    def test_splits_samples_into_distinct_windows(self) -> None:
        records = [
            sample(1_000_000.0, 25.0, 0.1),
            sample(1_000_030.0, 25.0, 0.1),
            sample(1_003_000.0, 30.0, 0.2),
        ]

        windows = aggregate_day.aggregate_windows(records, 1800.0)

        assert len(windows) == 2
        assert [window["window_samples"] for window in windows] == [2, 1]
        assert windows[1]["dht11"]["t_c"] == pytest.approx(30.0)
        assert windows[1]["window_seconds"] == pytest.approx(0.0)

    def test_rejects_non_positive_window(self) -> None:
        with pytest.raises(ValueError):
            aggregate_day.aggregate_windows([], 0)


class TestOutputLayout:
    def test_written_windows_are_readable_by_analyze_day(self, tmp_path: Path) -> None:
        records = [
            sample(1_000_000.0, 24.0, 0.10),
            sample(1_000_030.0, 26.0, 0.30),
        ]
        windows = aggregate_day.aggregate_windows(records, 1800.0)
        written = aggregate_day.write_windows(
            windows, tmp_path / "janelas", 1800.0, [tmp_path / "origem.jsonl"]
        )

        assert len(written) == 1
        day_dir = written[0].parent
        meta = json.loads((day_dir / "meta.json").read_text(encoding="utf-8"))
        assert meta["window_s"] == pytest.approx(1800.0)
        assert meta["windows"] == 1
        assert meta["samples"] == 2

        paths = analyze_day.resolve_inputs(tmp_path / "janelas")
        assert [path.name for path in paths] == ["stream.jsonl"]
        dataset = analyze_day.load_dataset(paths)
        assert len(dataset.timestamps) == 1

    def test_invalid_lines_are_skipped(self, tmp_path: Path) -> None:
        path = tmp_path / "stream.jsonl"
        path.write_text(
            "{nao e json}\n" + json.dumps(sample(1_000_000.0, 25.0, 0.1)) + "\n",
            encoding="utf-8",
        )

        records = aggregate_day.load_records([path])

        assert len(records) == 1
