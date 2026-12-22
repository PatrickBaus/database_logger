"""
Tests for the files, that keep the events, if the logger is stopped, before they are written to the database.
"""

import logging
from decimal import Decimal
from pathlib import Path

import pytest

from event_store import EventStore

EVENTS = [
    {"timestamp": Decimal("1700000000.123456789"), "uuid": "a", "sid": -1, "value": Decimal("0.10")},
    {"value": 12345678901234567890, "nested": {"decimal": None, "text": "°C"}},
    None,
]


def test_the_events_are_restored_exactly(tmp_path):
    """The events are the same after a restart. The numbers do not lose any digits."""
    EventStore(tmp_path).save(EVENTS)

    restored = EventStore(tmp_path).load()

    assert restored == EVENTS
    assert str(restored[0]["value"]) == "0.10"


def test_the_files_are_kept_until_they_are_cleared(tmp_path):
    """Loading the events does not remove them, so that they are not lost, if the logger is killed afterwards."""
    EventStore(tmp_path).save(EVENTS)
    store = EventStore(tmp_path)

    assert store.load() == EventStore(tmp_path).load() == EVENTS
    store.clear()

    assert not list(tmp_path.iterdir())


def test_saving_replaces_the_files_loaded_before(tmp_path):
    """The events saved again are not duplicated, those of the files, that this store does not know, are kept."""
    EventStore(tmp_path).save([1])
    EventStore(tmp_path).save([2])
    store = EventStore(tmp_path)
    assert store.load() == [1, 2]
    EventStore(tmp_path).save([3])

    store.save([2])

    assert EventStore(tmp_path).load() == [3, 2]


def test_the_files_are_kept_if_saving_fails(tmp_path, monkeypatch):
    """If the new file cannot be written, e.g. because the disk is full, the events saved before are not removed."""
    store = EventStore(tmp_path)
    store.save([1])

    def fail(_descriptor: int) -> None:
        raise OSError("disk full")

    monkeypatch.setattr("os.fsync", fail)
    with pytest.raises(OSError, match="disk full"):
        store.save([1, 2])

    assert EventStore(tmp_path).load() == [1]


@pytest.mark.parametrize("content", [b"[1\n", b"\xff\n", b'{"decimal": "one"}\n', b'{"decimal": 1.5}\n{'])
def test_a_file_that_cannot_be_read_is_kept(content, tmp_path, caplog):
    """A damaged file is logged and never removed. It does not affect the other files."""
    damaged = tmp_path / "events-0.jsonl"
    damaged.write_bytes(content)
    EventStore(tmp_path).save([1])
    store = EventStore(tmp_path)

    assert store.load() == [1]
    store.clear()

    assert list(tmp_path.iterdir()) == [damaged]
    assert [record.levelno for record in caplog.records] == [logging.ERROR]


def test_a_file_that_cannot_be_removed_is_logged(tmp_path, monkeypatch, caplog):
    """The logger keeps running, if it cannot remove a file."""
    store = EventStore(tmp_path)
    store.save([1])

    def fail(_path: Path, missing_ok: bool) -> None:
        raise PermissionError(f"not allowed, {missing_ok=}")

    monkeypatch.setattr(Path, "unlink", fail)
    store.clear()

    assert [record.levelno for record in caplog.records] == [logging.ERROR]
