"""
Tests for the helper functions of the database logger.
"""

from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from database_logger import DatabaseLogger

SENSOR_UUID = "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e"


def test_parse_event():
    """
    Test converting a valid event to the parameters of the insert statement. The sid is optional and defaults to 0.
    """
    event = {"timestamp": Decimal("1700000000.5"), "uuid": SENSOR_UUID, "sid": 3, "value": Decimal("1.5")}
    timestamp = datetime.fromtimestamp(1700000000.5, timezone.utc)

    # pylint: disable-next=protected-access
    assert DatabaseLogger._parse_event(event) == (timestamp, UUID(SENSOR_UUID), 3, Decimal("1.5"))
    del event["sid"]
    # pylint: disable-next=protected-access
    assert DatabaseLogger._parse_event(event) == (timestamp, UUID(SENSOR_UUID), 0, Decimal("1.5"))


def test_parse_event_replaces_invalid_timestamp():
    """
    Test that a timestamp, that is out of range, is replaced by the current time.
    """
    event = {"timestamp": Decimal("1e30"), "uuid": SENSOR_UUID, "value": 1}

    # pylint: disable-next=protected-access
    timestamp = DatabaseLogger._parse_event(event)[0]

    assert abs((datetime.now(timezone.utc) - timestamp).total_seconds()) < 60


@pytest.mark.parametrize(
    "event",
    [
        {"uuid": SENSOR_UUID, "value": 1},  # no timestamp
        {"timestamp": "now", "uuid": SENSOR_UUID, "value": 1},
        {"timestamp": None, "uuid": SENSOR_UUID, "value": 1},
        {"timestamp": 1700000000, "value": 1},  # no uuid
        {"timestamp": 1700000000, "uuid": "not a uuid", "value": 1},
        {"timestamp": 1700000000, "uuid": 5, "value": 1},
        {"timestamp": 1700000000, "uuid": None, "value": 1},
        {"timestamp": 1700000000, "uuid": SENSOR_UUID},  # no value
        ["not", "an", "object"],
        42,
        None,
    ],
)
def test_parse_event_rejects_malformed_events(event):
    """
    Test that malformed events only raise the errors, that are caught by the consumer.
    """
    with pytest.raises((KeyError, TypeError, ValueError)):
        # pylint: disable-next=protected-access
        DatabaseLogger._parse_event(event)
