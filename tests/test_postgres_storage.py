"""Tests for PostgreSQL sensor-reading persistence."""

from __future__ import annotations

import json

import psycopg
import pytest

from ArduinoSensorsStream.storage.postgres import PostgresStorage


def test_missing_password_fails_explicitly(monkeypatch):
    monkeypatch.delenv("TEST_SENSOR_DB_PASSWORD", raising=False)
    storage = PostgresStorage({
        "host": "localhost",
        "port": 5432,
        "dbname": "sensors",
        "user": "sensor_writer",
        "password_env": "TEST_SENSOR_DB_PASSWORD",
    })

    with pytest.raises(RuntimeError, match="TEST_SENSOR_DB_PASSWORD"):
        storage.start()


def test_start_creates_table_and_index_and_stores_json(monkeypatch, mocker):
    monkeypatch.setenv("TEST_SENSOR_DB_PASSWORD", "test-password")
    connection = mocker.Mock()
    connect = mocker.patch("ArduinoSensorsStream.storage.postgres.psycopg.connect",
                           return_value=connection)
    storage = PostgresStorage({
        "host": "localhost",
        "port": 5432,
        "dbname": "sensors",
        "user": "sensor_writer",
        "password_env": "TEST_SENSOR_DB_PASSWORD",
    })
    reading = {"sensor": "DHT11", "temperature_c": 21.5}

    storage.start()
    storage.record_reading(reading)

    connect.assert_called_once_with(
        host="localhost",
        port=5432,
        dbname="sensors",
        user="sensor_writer",
        password="test-password",
        connect_timeout=5,
        autocommit=True,
    )
    assert connection.execute.call_count == 4
    insert_call = connection.execute.call_args
    assert "INSERT INTO sensor_readings" in insert_call.args[0]
    assert json.loads(insert_call.args[1][0]) == reading

    storage.stop()
    connection.close.assert_called_once()


def test_failed_insert_closes_connection_and_next_reading_reconnects(
    monkeypatch, mocker
):
    monkeypatch.setenv("TEST_SENSOR_DB_PASSWORD", "test-password")
    failed_connection = mocker.Mock()
    failed_connection.execute.side_effect = [
        None,  # CREATE TABLE sensor_readings
        None,  # CREATE INDEX
        None,  # CREATE TABLE sensor_aggregates
        psycopg.OperationalError("connection lost"),
    ]
    recovered_connection = mocker.Mock()
    connect = mocker.patch(
        "ArduinoSensorsStream.storage.postgres.psycopg.connect",
        side_effect=[failed_connection, recovered_connection],
    )
    storage = PostgresStorage({
        "host": "localhost",
        "port": 5432,
        "dbname": "sensors",
        "user": "sensor_writer",
        "password_env": "TEST_SENSOR_DB_PASSWORD",
    })

    storage.start()
    with pytest.raises(psycopg.OperationalError, match="connection lost"):
        storage.record_reading({"sensor": "DHT11"})
    failed_connection.close.assert_called_once()

    storage.record_reading({"sensor": "DHT11", "temperature_c": 22.0})
    assert connect.call_count == 2
    assert recovered_connection.execute.call_count == 4
    storage.stop()
