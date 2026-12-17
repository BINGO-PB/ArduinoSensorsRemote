"""Testes da media por janela que vai para o banco."""

from __future__ import annotations

import json

import psycopg
import pytest

from ArduinoSensorsStream.storage.aggregation import (
    WindowAccumulator,
    WindowAggregator,
)
from ArduinoSensorsStream.storage.postgres import PostgresStorage, merge_stats


def make_reading(t: float = 20.0, rh: float = 50.0, v: float = 4.8, i: float = 0.16) -> dict:
    return {
        "sensor": "INA_CASE",
        "dht11": {"t_c": t, "rh": rh},
        "ina3221": {
            "channel_1": {"bus_voltage_v": v, "current_a": i},
            "channel_2": {"bus_voltage_v": v, "current_a": i},
            "channel_3": {"bus_voltage_v": v, "current_a": i},
        },
        "health": {"arduino": {"status": "ok"}},
        "timestamp": 1_796_000_000.0,
    }


class TestWindowAccumulator:
    def test_mean_min_max_and_count(self):
        acc = WindowAccumulator()
        for temperature in (10.0, 20.0, 30.0):
            acc.add(make_reading(t=temperature))

        stat = acc.payload()["dht11"]["t_c"]

        assert stat["avg"] == pytest.approx(20.0)
        assert stat["min"] == 10.0
        assert stat["max"] == 30.0
        assert stat["n"] == 3
        assert stat["sum"] == pytest.approx(60.0)
        assert acc.readings == 3

    def test_ignores_missing_boolean_and_nan_values(self):
        acc = WindowAccumulator()
        acc.add({"dht11": {"t_c": None, "rh": True}})
        acc.add({"dht11": {"t_c": float("nan")}})
        acc.add({"dht11": {"rh": 55.0}})

        payload = acc.payload()

        assert "t_c" not in payload.get("dht11", {})
        assert payload["dht11"]["rh"]["n"] == 1
        assert payload["dht11"]["rh"]["avg"] == pytest.approx(55.0)
        assert acc.readings == 3

    def test_keeps_reading_shape(self):
        acc = WindowAccumulator()
        acc.add(make_reading())

        payload = acc.payload()

        assert payload["ina3221"]["channel_2"]["current_a"]["avg"] == pytest.approx(0.16)
        assert "health" not in payload


class TestWindowAggregator:
    def test_flushes_on_aligned_boundary(self):
        flushed: list[tuple] = []
        now = [1000.0]  # janela de 600 s -> inicio em 600
        agg = WindowAggregator(
            600, lambda *args: flushed.append(args), clock=lambda: now[0]
        )

        agg.add(make_reading(t=10.0))
        assert flushed == []

        now[0] = 1200.0  # cruzou o limite de 1200
        agg.add(make_reading(t=30.0))

        assert len(flushed) == 1
        start, end, samples, payload = flushed[0]
        assert (start, end, samples) == (600, 1200, 1)
        assert payload["dht11"]["t_c"]["avg"] == pytest.approx(10.0)

    def test_flush_persists_the_partial_window(self):
        flushed: list[tuple] = []
        agg = WindowAggregator(
            600, lambda *args: flushed.append(args), clock=lambda: 1000.0
        )
        agg.add(make_reading(t=10.0))
        agg.add(make_reading(t=20.0))

        agg.flush()

        assert len(flushed) == 1
        assert flushed[0][:3] == (600, 1200, 2)
        assert flushed[0][3]["dht11"]["t_c"]["avg"] == pytest.approx(15.0)
        agg.flush()  # nada acumulado: nao grava de novo
        assert len(flushed) == 1

    def test_partial_window_below_min_samples_is_dropped(self):
        flushed: list[tuple] = []
        agg = WindowAggregator(
            600,
            lambda *args: flushed.append(args),
            min_samples=5,
            clock=lambda: 1000.0,
        )
        agg.add(make_reading())
        agg.add(make_reading())

        agg.flush()

        assert flushed == []

    def test_rejects_non_positive_window(self):
        with pytest.raises(ValueError):
            WindowAggregator(0, lambda *args: None)


class TestMergeStats:
    def test_merges_partial_windows_from_a_restart(self):
        first = {
            "dht11": {
                "t_c": {"avg": 10.0, "min": 10.0, "max": 10.0, "n": 1, "sum": 10.0}
            }
        }
        second = {
            "dht11": {
                "t_c": {"avg": 20.0, "min": 18.0, "max": 22.0, "n": 2, "sum": 40.0}
            }
        }

        merged = merge_stats(first, second)["dht11"]["t_c"]

        assert merged["avg"] == pytest.approx(50.0 / 3)
        assert merged["min"] == 10.0
        assert merged["max"] == 22.0
        assert merged["n"] == 3
        assert merged["sum"] == pytest.approx(50.0)


class TestPostgresAggregates:
    def _storage(self, mocker, monkeypatch, **extra):
        monkeypatch.setenv("TEST_SENSOR_DB_PASSWORD", "test-password")
        connection = mocker.Mock()
        mocker.patch(
            "ArduinoSensorsStream.storage.postgres.psycopg.connect",
            return_value=connection,
        )
        config = {
            "host": "localhost",
            "port": 5432,
            "dbname": "sensors",
            "user": "sensor_writer",
            "password_env": "TEST_SENSOR_DB_PASSWORD",
            **extra,
        }
        return PostgresStorage(config), connection

    def test_inserts_a_new_window(self, mocker, monkeypatch):
        storage, connection = self._storage(mocker, monkeypatch, store_raw=False)
        connection.execute.return_value.fetchone.return_value = None
        payload = {"dht11": {"t_c": {"avg": 1.0, "min": 1.0, "max": 1.0, "n": 1, "sum": 1.0}}}

        storage.start()
        storage.record_aggregate(1_700_000_000, 1_700_000_600, 60, payload)

        sql, params = connection.execute.call_args.args
        assert "INSERT INTO sensor_aggregates" in sql
        assert params[0] == 600  # window_s derivado de window_end - window_start
        assert params[3] == 60  # amostras
        assert json.loads(params[4]) == payload

    def test_merges_with_an_existing_partial_window(self, mocker, monkeypatch):
        storage, connection = self._storage(mocker, monkeypatch)
        previous = {
            "dht11": {
                "t_c": {"avg": 10.0, "min": 10.0, "max": 10.0, "n": 1, "sum": 10.0}
            }
        }
        connection.execute.return_value.fetchone.return_value = (1, previous)
        payload = {
            "dht11": {
                "t_c": {"avg": 30.0, "min": 30.0, "max": 30.0, "n": 1, "sum": 30.0}
            }
        }

        storage.start()
        storage.record_aggregate(1_700_000_000, 1_700_000_600, 1, payload)

        sql, params = connection.execute.call_args.args
        assert sql.startswith("UPDATE sensor_aggregates")
        assert params[1] == 2  # amostras somadas
        merged = json.loads(params[2])["dht11"]["t_c"]
        assert merged["avg"] == pytest.approx(20.0)
        assert merged["n"] == 2

    def test_raw_readings_are_skipped_when_disabled(self, mocker, monkeypatch):
        storage, connection = self._storage(mocker, monkeypatch, store_raw=False)

        storage.record_reading({"dht11": {"t_c": 20.0}})

        assert connection.execute.call_count == 0

    def test_aggregate_failure_closes_the_connection(self, mocker, monkeypatch):
        storage, connection = self._storage(mocker, monkeypatch)
        connection.execute.return_value.fetchone.return_value = None
        connection.execute.side_effect = [
            None,  # CREATE TABLE sensor_readings
            None,  # CREATE INDEX
            None,  # CREATE TABLE sensor_aggregates
            psycopg.OperationalError("connection lost"),
        ]
        storage.start()

        with pytest.raises(psycopg.OperationalError):
            storage.record_aggregate(1, 2, 1, {"dht11": {}})

        connection.close.assert_called_once()
