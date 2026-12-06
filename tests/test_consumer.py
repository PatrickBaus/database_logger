"""
Tests for the database consumer, that writes the events to the database.
"""

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID

import asyncpg
import pytest

from database_logger import POSTGRES_STMS, DatabaseLogger

SENSOR_UUID = "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e"


class FakeConnection:  # pylint: disable=too-few-public-methods
    """
    A stand-in for the asyncpg connection, that records the rows written. It rejects rows with a `None` value and
    reports rows, that it has already seen, as duplicates.
    """

    def __init__(self):
        self.batches = []
        self.stored = set()

    async def fetch(self, statement, times, uuids, sids, values):
        """Store a batch of rows or reject all of them. Returns the position of the duplicates like the database."""
        assert statement == POSTGRES_STMS["insert_data"]
        rows = list(zip(times, uuids, sids, values))
        if any(value is None for value in values):
            raise asyncpg.exceptions.NotNullViolationError("null value")
        self.batches.append(rows)
        duplicates = []
        for index, (time, uuid, sid, _) in enumerate(rows, start=1):
            if (time, uuid, sid) in self.stored:
                duplicates.append({"idx": index})
            self.stored.add((time, uuid, sid))
        return duplicates


def create_event(index: int, **kwargs):
    """Create a valid Kraken data event."""
    return {"timestamp": Decimal(1700000000 + index), "uuid": SENSOR_UUID, "sid": 0, "value": index} | kwargs


def create_row(index: int):
    """Create the database row matching the event created by `create_event()`."""
    return datetime.fromtimestamp(1700000000 + index, timezone.utc), UUID(SENSOR_UUID), 0, index


def test_insert_events_as_batch():
    """
    Test that all events are written in a single round trip.
    """
    conn = FakeConnection()

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, [create_event(i) for i in range(10)]))

    assert conn.batches == [[create_row(i) for i in range(10)]]


@pytest.mark.parametrize(
    "invalid_event",
    [
        {"timestamp": Decimal(1700000000), "uuid": "not a uuid", "value": 1},
        {"timestamp": Decimal(1700000000), "uuid": SENSOR_UUID},
        {"uuid": SENSOR_UUID, "value": 1},
        {"timestamp": "now", "uuid": SENSOR_UUID, "value": 1},
        ["not", "a", "dict"],
        42,
    ],
)
def test_insert_events_drops_malformed_events(invalid_event, caplog):
    """
    Test that malformed events are dropped and logged without affecting the other events.
    """
    conn = FakeConnection()

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, [create_event(0), invalid_event, create_event(1)]))

    assert conn.batches == [[create_row(0), create_row(1)]]
    assert [record.getMessage() for record in caplog.records] == [
        f"Invalid data received ({invalid_event}). Dropping it."
    ]


def test_insert_events_without_valid_events():
    """
    Test that the database is not bothered if there is nothing to write.
    """
    conn = FakeConnection()

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, [{"uuid": "not a uuid"}]))

    assert not conn.batches


def test_insert_events_falls_back_to_single_rows(caplog):
    """
    Test that the good rows are stored and the bad row is logged, if the database rejects a batch.
    """
    conn = FakeConnection()
    events = [create_event(0), create_event(1, value=None), create_event(2)]

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, events))

    assert conn.batches == [[create_row(0)], [create_row(2)]]
    assert [record.getMessage() for record in caplog.records] == [f"Invalid data received ({events[1]}). Dropping it."]


def test_insert_events_logs_duplicates(caplog):
    """
    Test that the events, which are reported as duplicates by the database, are logged.
    """
    conn = FakeConnection()
    events = [create_event(0), create_event(1), create_event(0), create_event(2)]

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, events))

    assert [record.getMessage() for record in caplog.records] == [
        f"Duplicate data received ({events[2]}). Dropping it."
    ]


def test_insert_events_logs_duplicates_in_fallback(caplog):
    """
    Test that duplicates are logged as well, if the rows are inserted one by one.
    """
    conn = FakeConnection()
    events = [create_event(0), create_event(1, value=None), create_event(0)]

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, events))

    assert [record.getMessage() for record in caplog.records] == [
        f"Invalid data received ({events[1]}). Dropping it.",
        f"Duplicate data received ({events[2]}). Dropping it.",
    ]
