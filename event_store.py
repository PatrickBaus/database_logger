"""
The queue of the events, that wait to be written to the database, and the files, that keep them, if the logger is
stopped before they are written.
"""

import asyncio
import itertools
import json
import logging
import os
from collections.abc import Iterable
from contextlib import suppress
from decimal import Decimal
from pathlib import Path
from time import time_ns
from typing import Any, Generic, TypeVar

__all__ = ["Backlog", "EventStore"]

EventT = TypeVar("EventT")

# The key of a JSON object, that stands for a Decimal. JSON itself only knows floats, which are not exact.
DECIMAL_KEY = "decimal"


def _encode_decimal(value: Any) -> dict[str, str]:
    """Convert a Decimal, the only type of an event, that JSON does not know."""
    return {DECIMAL_KEY: str(value)}


def _decode_decimal(value: dict[str, Any]) -> Any:
    """The reverse of `_encode_decimal()`. Other objects are returned as they are."""
    return Decimal(value[DECIMAL_KEY]) if value.keys() == {DECIMAL_KEY} else value


class EventStore:
    """
    Stores events in a directory, one JSON document per line. A file is complete, once it has its final name, and is
    only removed by `clear()` or replaced by `save()`, so the events are not lost, if the logger is killed at any time.

    Parameters
    ----------
    directory: Path
        The directory of the files. It must exist and be used by a single logger only.
    """

    def __init__(self, directory: Path):
        self.__logger = logging.getLogger(__name__)
        self.__directory = directory
        self.__files: list[Path] = []  # The files with events, that are not known to be in the database

    def is_writable(self) -> bool:
        """Return `True`, if files can be created in the directory."""
        return self.__directory.is_dir() and os.access(self.__directory, os.W_OK | os.X_OK)

    def load(self) -> list[Any]:
        """
        Read the events saved by the previous runs. The files are kept until `clear()` or `save()` is called. A file,
        that cannot be read, is logged and never removed.

        Returns
        -------
        list
            The events, the oldest file first
        """
        events: list[Any] = []
        for path in sorted(self.__directory.glob("events-*.jsonl")):
            try:
                lines = path.read_text(encoding="utf-8").splitlines()
                events.extend([json.loads(line, object_hook=_decode_decimal) for line in lines])
            except (OSError, ValueError, ArithmeticError) as exc:  # A Decimal, that is not valid, is an ArithmeticError
                self.__logger.error("Cannot read the saved events in '%s': %s. Keeping the file.", path, exc)
            else:
                self.__files.append(path)
        return events

    def save(self, events: Iterable[Any]) -> None:
        """
        Write the events to a new file, then remove the files loaded or saved before. The events must include those of
        these files, that are not in the database.

        Parameters
        ----------
        events: iterable
            The events to be saved

        Raises
        ------
        OSError
            If the file cannot be written. The other files are kept.
        """
        path = self.__directory / f"events-{time_ns()}.jsonl"
        unfinished = self.__directory / "unfinished.tmp"
        with unfinished.open("w", encoding="utf-8") as file:
            file.writelines(json.dumps(event, default=_encode_decimal) + "\n" for event in events)
            file.flush()
            os.fsync(file.fileno())
        unfinished.replace(path)
        self.clear()
        self.__files.append(path)

    def clear(self) -> None:
        """Remove the files loaded or saved before, because their events are in the database or in another file."""
        while self.__files:
            path = self.__files.pop()
            try:
                path.unlink(missing_ok=True)
            except OSError as exc:
                self.__logger.error("Cannot remove the saved events in '%s': %s.", path, exc)


class Backlog(Generic[EventT]):
    """
    The events, that are not in the database yet: those in the queue and those, that the consumers are writing. They are
    kept in memory, and saved to the directory given to `load()`, when the logger is stopped.
    """

    def __init__(self) -> None:
        self.__logger = logging.getLogger(__name__)
        self.__store: EventStore | None = None
        self.queue: asyncio.Queue[EventT] = asyncio.Queue()
        # The events, that the consumers have taken from the queue, but not written yet. One list per consumer.
        self.batches: list[list[EventT]] = []

    def load(self, directory: Path) -> None:
        """
        Put the saved events into the queue, and use the directory to save events from now on.

        Parameters
        ----------
        directory: Path
            The directory of the saved events
        """
        self.__store = EventStore(directory)
        if not self.__store.is_writable():
            self.__logger.error(
                "Cannot write to the directory '%s' (QUEUE_DIRECTORY). Events will be lost, if the logger is stopped,"
                " while the database is down.",
                directory,
            )
        events = self.__store.load()
        for event in events:
            self.queue.put_nowait(event)
        if events:
            self.__logger.info("Loaded %i saved event(s), that are not in the database yet.", len(events))

    async def clear_when_written(self) -> None:
        """Wait until all events are in the database, then remove the saved ones."""
        await self.queue.join()
        if self.__store is not None:
            self.__store.clear()

    async def write_or_save(self, timeout: float | None) -> None:
        """
        Wait for the consumers to write the events to the database. If they do not get it done in time, save the events
        for the next start. No events must be added in the meantime.

        Parameters
        ----------
        timeout: float or None
            The time in seconds to wait. None to save the events immediately.
        """
        if timeout is not None and (events := self._unwritten()):
            # Save them first, the logger might be killed, before the database has stored them
            self._save(events)
            with suppress(TimeoutError):
                await asyncio.wait_for(self.clear_when_written(), timeout=timeout)

        if not (events := self._unwritten()):
            return
        if self._save(events):
            self.__logger.warning(
                "Saved %i event(s), that are not in the database yet, for the next start.", len(events)
            )
        else:
            self.__logger.error("%i event(s), that are not in the database yet, are lost.", len(events))

    def _unwritten(self) -> list[EventT]:
        """Return the events, that are not known to be in the database. They stay in the queue."""
        events = list(itertools.chain.from_iterable(self.batches))
        for _ in range(self.queue.qsize()):
            event = self.queue.get_nowait()
            events.append(event)
            # Put it back, before it is marked as done, so that nobody takes the queue for finished
            self.queue.put_nowait(event)
            self.queue.task_done()
        return events

    def _save(self, events: list[EventT]) -> bool:
        """Save the events for the next start. Return `False`, if this is not possible."""
        if self.__store is None:
            return False
        try:
            self.__store.save(events)
        except OSError as exc:
            self.__logger.error("Cannot save the queued events: %s.", exc)
            return False
        return True
