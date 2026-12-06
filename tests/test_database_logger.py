"""
Tests for the helper functions of the database logger.
"""

import logging

import pytest
from decouple import UndefinedValueError

from database_logger import load_secret, parse_log_level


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
