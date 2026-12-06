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


class FakeConnection:
    """A stand-in for the asyncpg connection, that records the rows written and rejects rows with a `None` value."""

    def __init__(self):
        self.batches = []
        self.single_rows = []

    async def executemany(self, statement, rows):
        """Store a batch of rows or reject all of them."""
        assert statement == POSTGRES_STMS["insert_data"]
        if any(row[3] is None for row in rows):
            raise asyncpg.exceptions.NotNullViolationError("null value")
        self.batches.append(list(rows))

    async def execute(self, statement, *row):
        """Store a single row or reject it."""
        assert statement == POSTGRES_STMS["insert_data"]
        if row[3] is None:
            raise asyncpg.exceptions.NotNullViolationError("null value")
        self.single_rows.append(row)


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
    assert not conn.single_rows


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
def test_insert_events_drops_malformed_events(invalid_event):
    """
    Test that malformed events are dropped without affecting the other events.
    """
    conn = FakeConnection()

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, [create_event(0), invalid_event, create_event(1)]))

    assert conn.batches == [[create_row(0), create_row(1)]]


def test_insert_events_without_valid_events():
    """
    Test that the database is not bothered if there is nothing to write.
    """
    conn = FakeConnection()

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, [{"uuid": "not a uuid"}]))

    assert not conn.batches
    assert not conn.single_rows


def test_insert_events_falls_back_to_single_rows():
    """
    Test that the good rows are stored, if the database rejects a batch.
    """
    conn = FakeConnection()
    events = [create_event(0), create_event(1, value=None), create_event(2)]

    # pylint: disable-next=protected-access
    asyncio.run(DatabaseLogger()._insert_events(conn, events))

    assert not conn.batches
    assert conn.single_rows == [create_row(0), create_row(2)]
