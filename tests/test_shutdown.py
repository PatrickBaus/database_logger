"""
Tests for the events, that are not in the database yet, when the logger is stopped.
"""

import asyncio
import logging
import os
import signal
from collections.abc import Awaitable, Callable
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest

import database_logger
from database_logger import DatabaseLogger, main
from event_store import EventStore
from tests.fake_database import SENSOR_UUID, FakeConnection
from tests.helpers import TEST_TIMEOUT

EVENTS = [
    {"timestamp": Decimal(1700000000 + i), "uuid": SENSOR_UUID, "sid": 0, "value": Decimal("21.5")} for i in range(2500)
]


@pytest.fixture(name="queue_directory")
def fixture_queue_directory(monkeypatch, tmp_path) -> Path:
    """Set the environment of the logger with a directory for the events. Stopping the logger is fast."""
    monkeypatch.chdir(tmp_path)
    directory = tmp_path / "queue"
    directory.mkdir()
    for name, value in {
        "MQTT_HOST": "broker",
        "DATABASE_HOST": "database",
        "DATABASE_USER": "user",
        "DATABASE_PASSWORD": "secret",
        "QUEUE_DIRECTORY": str(directory),
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(database_logger, "SHUTDOWN_WRITE_TIMEOUT", 0.2)
    monkeypatch.setattr(database_logger, "SHUTDOWN_DISCONNECT_TIMEOUT", 0.01)
    return directory


def stop() -> None:
    """Tell the logger to stop."""
    os.kill(os.getpid(), signal.SIGTERM)


def run_logger(
    monkeypatch, connect: Callable[..., Awaitable[FakeConnection]], producer: Callable[[asyncio.Queue], Awaitable[None]]
) -> None:
    """Run the logger with the fake database and the fake producer, until it is stopped."""

    async def mqtt_producer(_self, mqtt_config, output_queue) -> None:  # pylint: disable=unused-argument
        await producer(output_queue)
        await asyncio.Event().wait()

    monkeypatch.setattr(asyncpg, "connect", connect)
    monkeypatch.setattr(DatabaseLogger, "mqtt_producer", mqtt_producer)

    async def run() -> int:
        async with asyncio.timeout(TEST_TIMEOUT):
            return await main()

    assert asyncio.run(run()) == 0


async def no_database(**_kwargs) -> FakeConnection:
    """The database is down."""
    raise ConnectionRefusedError


async def receive_and_stop(queue: asyncio.Queue) -> None:
    """Receive all events, then stop, before they can be written."""
    for event in EVENTS:
        queue.put_nowait(event)
    stop()


def errors(caplog) -> list[str]:
    """Return the errors logged by the logger, that are not about the connection to the database."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.ERROR and "Connection" not in record.getMessage()
    ]


def test_the_queue_is_written_to_the_database(queue_directory, monkeypatch, caplog):
    """The events, that are in the queue, when the logger is stopped, are written to the database."""
    # The logger only waits as long as it takes to write the events, which may be long on a slow computer
    monkeypatch.setattr(database_logger, "SHUTDOWN_WRITE_TIMEOUT", TEST_TIMEOUT)
    connections = []

    async def connect(**_kwargs) -> FakeConnection:
        await asyncio.sleep(0.05)  # The logger is stopped, while the consumers are still connecting
        connections.append(FakeConnection())
        return connections[-1]

    run_logger(monkeypatch, connect, receive_and_stop)

    assert sum(len(connection.stored) for connection in connections) == len(EVENTS)
    assert all(connection.closed for connection in connections)
    assert not list(queue_directory.iterdir())
    assert not errors(caplog)


def test_the_queue_is_saved_while_the_database_is_down(queue_directory, monkeypatch, caplog):
    """If the database is down, the events are saved and written to the database, when the logger runs again."""
    run_logger(monkeypatch, no_database, receive_and_stop)

    assert EventStore(queue_directory).load() == EVENTS
    assert f"Saved {len(EVENTS)} event(s)" in caplog.text

    connection = FakeConnection()

    async def connect(**_kwargs) -> FakeConnection:
        return connection

    async def stop_when_written(_queue: asyncio.Queue) -> None:
        while list(queue_directory.iterdir()):
            await asyncio.sleep(0.01)
        stop()

    run_logger(monkeypatch, connect, stop_when_written)

    assert len(connection.stored) == len(EVENTS)
    assert not errors(caplog)


def test_events_being_written_are_saved(queue_directory, monkeypatch):
    """If the database stops answering, the events, that the consumers have taken from the queue, are saved as well."""

    async def never_answer(*_args) -> list:
        await asyncio.Event().wait()
        return []

    async def connect(**_kwargs) -> FakeConnection:
        connection = FakeConnection()
        monkeypatch.setattr(connection, "fetch", never_answer)
        return connection

    async def receive_and_stop_later(queue: asyncio.Queue) -> None:
        for event in EVENTS:
            queue.put_nowait(event)
        while not queue.empty():
            await asyncio.sleep(0)
        stop()

    run_logger(monkeypatch, connect, receive_and_stop_later)

    saved = EventStore(queue_directory).load()
    assert sorted(saved, key=lambda event: event["timestamp"]) == EVENTS


def test_a_second_signal_does_not_wait_for_the_database(queue_directory, monkeypatch):
    """If the logger is told to stop again, it saves the events immediately. It does not wait for the timeout."""
    monkeypatch.setattr(database_logger, "SHUTDOWN_WRITE_TIMEOUT", 10 * TEST_TIMEOUT)

    async def receive_and_stop_twice(queue: asyncio.Queue) -> None:
        await receive_and_stop(queue)
        asyncio.get_running_loop().call_later(0.1, stop)

    run_logger(monkeypatch, no_database, receive_and_stop_twice)

    assert EventStore(queue_directory).load() == EVENTS


def test_the_broker_does_not_close_the_connection(queue_directory, monkeypatch):
    """The logger stops waiting for the broker after some time, and keeps the events received until then."""

    async def disconnect_slowly(queue: asyncio.Queue) -> None:
        stop()
        try:
            await asyncio.Event().wait()
        finally:
            try:
                await asyncio.Event().wait()
            finally:
                queue.put_nowait(EVENTS[0])

    run_logger(monkeypatch, no_database, disconnect_slowly)

    assert EventStore(queue_directory).load() == EVENTS[:1]


@pytest.mark.usefixtures("queue_directory")
def test_the_events_are_lost_without_a_directory(monkeypatch, caplog):
    """If there is no directory, the number of events lost is logged."""
    monkeypatch.delenv("QUEUE_DIRECTORY")

    run_logger(monkeypatch, no_database, receive_and_stop)

    assert errors(caplog) == [f"{len(EVENTS)} event(s), that are not in the database yet, are lost."]


def test_a_directory_that_is_not_writable(queue_directory, monkeypatch, caplog):
    """A missing directory is reported at startup already, and does not stop the logger."""
    queue_directory.rmdir()

    run_logger(monkeypatch, no_database, receive_and_stop)

    messages = errors(caplog)
    assert messages[0].startswith(f"Cannot write to the directory '{queue_directory}' (QUEUE_DIRECTORY).")
    assert messages[-1] == f"{len(EVENTS)} event(s), that are not in the database yet, are lost."
