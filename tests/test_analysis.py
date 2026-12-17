"""Testes do analisador de um dia de leitura (``tools/analyze_day.py``)."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Sequence

import pytest

TOOLS = Path(__file__).resolve().parents[1] / "tools"
if str(TOOLS) not in sys.path:
    sys.path.insert(0, str(TOOLS))

from analyze_day import (  # noqa: E402
    KEYS,
    Dataset,
    Event,
    compute_reference,
    detect,
    detect_frozen_messages,
    detect_gaps,
    flatten,
    group_events,
    is_relevant,
)

START = 1_700_000_000.0


def make_config(**overrides: Any) -> dict[str, Any]:
    config: dict[str, Any] = {
        "local_window_min": 5,
        "sigma_k": 6.0,
        "z_threshold": 4.5,
        "gap_factor": 5.0,
        "gap_min_seconds": 5.0,
        "merge_gap_seconds": 15.0,
        "min_event_seconds": 10.0,
        "min_event_samples": 10,
        "frozen_message_samples": 60,
        "thermal_slope_limit": 0.0,
        "resolution": {
            "temperature_c": 1.0,
            "humidity_pct": 1.0,
            "bus_voltage_v": 0.008,
            "current_a": 0.0004,
        },
        "deviation": {
            "temperature_c": 3.0,
            "humidity_pct": 5.0,
            "bus_voltage_v": 0.25,
            "current_a": 0.020,
        },
    }
    config.update(overrides)
    return config


def make_limits() -> dict[str, Any]:
    channels = {
        str(ch): {
            "name": f"canal {ch}",
            "bus_voltage_min_v": 4.75,
            "bus_voltage_max_v": 5.25,
            "current_min_a": 0.120,
            "current_max_a": 0.180,
        }
        for ch in (1, 2, 3)
    }
    return {"temperature": {"min_c": 0.0, "max_c": 60.0}, "channel": channels}


def build_dataset(series: dict[str, Sequence[float | None]], dt: float = 1.0) -> Dataset:
    size = len(next(iter(series.values())))
    dataset = Dataset()
    for index in range(size):
        values = {key: (series[key][index] if key in series else None) for key in KEYS}
        dataset.add(START + index * dt, values)
    return dataset


def run_detection(dataset: Dataset, cfg: dict[str, Any]):
    references: dict[str, Any] = {}
    levels: dict[str, Any] = {}
    for key in KEYS:
        reference, level = compute_reference(key, dataset, cfg)
        if reference is not None:
            references[key] = reference
            levels[key] = level
    return detect(dataset, references, levels, make_limits(), cfg)


# ---------------------------------------------------------------------
#  Normalizacao da mensagem
# ---------------------------------------------------------------------


class TestFlatten:
    def test_nested_envelope(self) -> None:
        values = flatten({
            "sensor": "INA_CASE",
            "timestamp": START,
            "dht11": {"t_c": 24.0, "rh": 45.0},
            "ina3221": {
                "i2c_address": "0x40",
                "channel_1": {"bus_voltage_v": 5.0, "current_a": 0.15},
            },
        })
        assert values["t_c"] == 24.0
        assert values["rh_pct"] == 45.0
        assert values["ch1_v"] == 5.0
        assert values["ch1_i"] == 0.15
        assert values["ch2_i"] is None

    def test_flat_dht11_record(self) -> None:
        values = flatten({"sensor": "DHT11", "temperature_c": 22.5, "humidity_pct": 55.0})
        assert values["t_c"] == 22.5
        assert values["rh_pct"] == 55.0
        assert values["ch1_i"] is None

    def test_nan_and_null_become_none(self) -> None:
        values = flatten({"dht11": {"t_c": None, "rh": float("nan")}})
        assert values["t_c"] is None
        assert values["rh_pct"] is None


# ---------------------------------------------------------------------
#  Relevancia de um evento
# ---------------------------------------------------------------------


class TestRelevance:
    def test_requires_persistence(self) -> None:
        brief = Event(key="ch1_i", target="CH1 Corrente", kind="UNDERCURRENT",
                      start=0.0, end=100.0, samples=2, worst=0.1, worst_ts=0.0)
        assert not is_relevant(brief, 10.0, 10)

    def test_requires_duration(self) -> None:
        short = Event(key="ch1_i", target="CH1 Corrente", kind="UNDERCURRENT",
                      start=0.0, end=2.0, samples=2, worst=0.1, worst_ts=0.0)
        assert not is_relevant(short, 10.0, 10)

    def test_gap_is_exempt_from_sample_count(self) -> None:
        gap = Event(key="acquisition", target="Aquisicao", kind="GAP",
                    start=0.0, end=90.0, samples=1, worst=90.0, worst_ts=90.0)
        assert is_relevant(gap, 10.0, 10)


# ---------------------------------------------------------------------
#  Deteccao
# ---------------------------------------------------------------------


class TestDetection:
    def test_quantized_voltage_is_not_flagged(self) -> None:
        """Sinal quantizado (LSB de 8 mV) com dithering nao gera falso positivo."""
        size = 1200
        voltages = [5.0 if index % 3 else 4.992 for index in range(size)]
        dataset = build_dataset({"ch1_v": voltages, "ch1_i": [0.150] * size})
        flags = run_detection(dataset, make_config())
        assert [f for f in flags if f.key == "ch1_v"] == []

    def test_tiny_current_ripple_is_not_flagged(self) -> None:
        """Ruido de um degrau do shunt (0,4 mA) nao deve ser considerado anomalia."""
        size = 1200
        currents = [0.150 if index % 4 else 0.1496 for index in range(size)]
        dataset = build_dataset({"ch1_i": currents, "ch1_v": [5.0] * size})
        flags = run_detection(dataset, make_config())
        assert [f for f in flags if f.key == "ch1_i"] == []

    def test_detects_voltage_sag_and_groups_one_event(self) -> None:
        size = 1200
        voltages = [5.0] * 600 + [4.2] * 60 + [5.0] * (size - 660)
        dataset = build_dataset({"ch1_v": voltages, "ch1_i": [0.150] * size})
        flags = run_detection(dataset, make_config())
        events = group_events(flags, make_config())

        sags = [event for event in events if event.kind == "VOLTAGE_SAG"]
        assert len(sags) == 1
        assert sags[0].samples >= 60
        assert is_relevant(sags[0], 10.0, 10)

    def test_detects_sustained_overcurrent_as_absolute_violation(self) -> None:
        size = 1200
        currents = [0.150] * 600 + [0.210] * 120 + [0.150] * (size - 720)
        dataset = build_dataset({"ch1_i": currents, "ch1_v": [5.0] * size})
        flags = run_detection(dataset, make_config())
        events = group_events(flags, make_config())

        over = [event for event in events if event.kind == "OVERCURRENT"]
        assert len(over) == 1
        assert over[0].worst == pytest.approx(0.210)

    def test_gap_is_detected_with_real_duration(self) -> None:
        size = 400
        dataset = build_dataset({"ch1_v": [5.0] * size})
        # remove 90 s de dados no meio da serie
        for index in range(200, 290):
            dataset.timestamps[index] += 90.0
        flags = detect_gaps(dataset, make_config())
        gaps = group_events(flags, make_config())

        assert len(gaps) == 1
        assert gaps[0].kind == "GAP"
        assert gaps[0].duration == pytest.approx(90.0, abs=1.0)
        assert is_relevant(gaps[0], 10.0, 10)

    def test_frozen_message_is_detected(self) -> None:
        size = 300
        dataset = build_dataset({"ch1_v": [5.0] * size, "ch1_i": [0.150] * size})
        flags = detect_frozen_messages(dataset, make_config())
        events = group_events(flags, make_config())

        assert len(events) == 1
        assert events[0].kind == "FROZEN"
        assert events[0].samples == size

    def test_varying_signal_is_not_frozen(self) -> None:
        size = 300
        dataset = build_dataset({
            "ch1_v": [5.0] * size,
            "ch1_i": [0.150 + (index % 7) * 0.0004 for index in range(size)],
        })
        assert detect_frozen_messages(dataset, make_config()) == []

    def test_slow_thermal_drift_is_not_flagged(self) -> None:
        """A deriva natural do dia nao pode virar anomalia."""
        size = 3600
        temperature = [float(round(24.0 + 2.0 * (index / size))) for index in range(size)]
        dataset = build_dataset({
            "t_c": temperature,
            "ch1_v": [5.0] * size,
            "ch1_i": [0.150] * size,
        })
        flags = run_detection(dataset, make_config(thermal_slope_limit=10.0))
        assert [f for f in flags if f.key == "t_c"] == []
