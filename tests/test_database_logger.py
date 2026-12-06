"""
Tests for the helper functions of the database logger.
"""

import errno
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID

import pytest
from decouple import UndefinedValueError

import database_logger
from database_logger import DatabaseLogger, SecretFileError, load_secret, parse_log_level

SENSOR_UUID = "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e"


@pytest.mark.parametrize(
    ["log_level", "result"],
    [
        ["DEBUG", logging.DEBUG],
        ["debug", logging.DEBUG],
        ["Warning", logging.WARNING],
        ["CRITICAL", logging.CRITICAL],
        [logging.ERROR, logging.ERROR],
        ["10", logging.DEBUG],
        ["foo", logging.INFO],
        ["", logging.INFO],
    ],
)
def test_parse_log_level(log_level, result):
    """
    Test parsing the log level from a number or a string. Unknown log levels default to INFO.
    """
    assert parse_log_level(log_level) == result


def test_load_secret_from_env(monkeypatch):
    """
    Test reading a secret from the environment variable.
    """
    monkeypatch.delenv("MY_SECRET_FILE", raising=False)
    monkeypatch.setenv("MY_SECRET", "foo")

    assert load_secret("MY_SECRET") == "foo"


def test_load_secret_from_file(monkeypatch, tmp_path):
    """
    Test reading a secret from a secrets file. The trailing newline must be removed.
    """
    secret_file = tmp_path / "my_secret"
    secret_file.write_text("bar\n", encoding="utf-8")
    monkeypatch.delenv("MY_SECRET", raising=False)
    monkeypatch.setenv("MY_SECRET_FILE", str(secret_file))

    assert load_secret("MY_SECRET") == "bar"


def test_load_secret_prefers_file(monkeypatch, tmp_path):
    """
    Test that the secrets file takes precedence over the environment variable.
    """
    secret_file = tmp_path / "my_secret"
    secret_file.write_text("bar", encoding="utf-8")
    monkeypatch.setenv("MY_SECRET", "foo")
    monkeypatch.setenv("MY_SECRET_FILE", str(secret_file))

    assert load_secret("MY_SECRET", default="baz") == "bar"


def test_load_secret_default(monkeypatch):
    """
    Test that the default value is returned, if the secret is neither set via file nor environment variable.
    """
    monkeypatch.delenv("MY_SECRET", raising=False)
    monkeypatch.delenv("MY_SECRET_FILE", raising=False)

    assert load_secret("MY_SECRET", default=None) is None
    assert load_secret("MY_SECRET", default="baz") == "baz"


def test_load_secret_undefined(monkeypatch):
    """
    Test that a missing secret without a default value raises an error.
    """
    monkeypatch.delenv("MY_SECRET", raising=False)
    monkeypatch.delenv("MY_SECRET_FILE", raising=False)

    with pytest.raises(UndefinedValueError):
        load_secret("MY_SECRET")


def test_load_secret_missing_file(monkeypatch, tmp_path):
    """
    Test that a secrets file, that does not exist, is reported with the name of its environment variable, and that
    the environment variable of the secret is not used in its place.
    """
    secret_file = tmp_path / "my_secret"
    monkeypatch.setenv("MY_SECRET", "foo")
    monkeypatch.setenv("MY_SECRET_FILE", str(secret_file))

    with pytest.raises(SecretFileError) as exc_info:
        load_secret("MY_SECRET", default="baz")

    assert str(exc_info.value) == f"MY_SECRET_FILE: Cannot read '{secret_file}': No such file or directory."


def test_load_secret_file_without_permission(monkeypatch, tmp_path):
    """
    Test that a secrets file, that must not be read by the logger, is reported with the name of its environment
    variable. The file cannot be protected from the superuser, so opening it is replaced here.
    """
    secret_file = tmp_path / "my_secret"

    def fake_open(file, *_args, **_kwargs):
        raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), file)

    monkeypatch.setattr(database_logger, "open", fake_open, raising=False)
    monkeypatch.delenv("MY_SECRET", raising=False)
    monkeypatch.setenv("MY_SECRET_FILE", str(secret_file))

    with pytest.raises(SecretFileError) as exc_info:
        load_secret("MY_SECRET")

    assert str(exc_info.value) == f"MY_SECRET_FILE: Cannot read '{secret_file}': Permission denied."


def test_load_secret_from_binary_file(monkeypatch, tmp_path):
    """
    Test that a secrets file, that is not a text file, is reported with the name of its environment variable and
    without any of its content.
    """
    secret_file = tmp_path / "my_secret"
    secret_file.write_bytes(b"bar\xff\n")
    monkeypatch.delenv("MY_SECRET", raising=False)
    monkeypatch.setenv("MY_SECRET_FILE", str(secret_file))

    with pytest.raises(SecretFileError) as exc_info:
        load_secret("MY_SECRET")

    assert str(exc_info.value) == f"MY_SECRET_FILE: '{secret_file}' is not a valid UTF-8 text file."
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__suppress_context__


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
