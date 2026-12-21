"""
A fake database server and its connections for the tests of the database consumer.
"""

import asyncio
from collections.abc import Callable
from decimal import Decimal
from uuid import UUID

import asyncpg

from database_logger import POSTGRES_STMS
from schema_migrations import latest_migration

# The uuid of the only sensor, that the fake database knows
SENSOR_UUID = "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e"


class FakeConnection:  # pylint: disable=too-many-instance-attributes
    """
    A stand-in for the asyncpg connection, that records the rows written. It rejects rows with a `None` value or a value
    that is not a number, reports rows, that it has already seen, as duplicates and only knows the sensor with the uuid
    `SENSOR_UUID`.

    Parameters
    ----------
    error: Exception, optional
        Raised instead of storing the rows, e.g. to simulate a connection, that is lost while writing.
    lost: bool, default=False
        Simulate a connection, that was lost while it was idle. asyncpg marks such a connection as closed.
    close_error: Exception, optional
        Raised when closing the connection, e.g. because the host does not answer.
    schema: str or None, default=the last migration
        The current migration of the migration log. None, if the database was migrated back to the initial schema.
    has_log: bool, default=True
        Set to `False` for a database, that was never migrated, i.e. without the migration log.
    """

    # pylint: disable-next=too-many-arguments,too-many-positional-arguments
    def __init__(
        self,
        error: Exception | None = None,
        lost: bool = False,
        close_error: Exception | None = None,
        schema: str | None = latest_migration(),
        has_log: bool = True,
    ):
        self.batches: list[list[tuple]] = []
        self.schema_checks = 0
        self.__schema = schema
        self.__has_log = has_log
        self.stored: set[tuple] = set()
        self.closed = False
        self.checks: list[float | None] = []  # The timeouts of the queries, that checked the connection
        self.close_timeout: float | None = None
        self.__error = error
        self.__lost = lost
        self.__close_error = close_error
        self.__termination_listeners: list[Callable[["FakeConnection"], None]] = []

    def add_termination_listener(self, callback: Callable[["FakeConnection"], None]) -> None:
        """Add a listener, that is called, when the connection is closed or lost."""
        self.__termination_listeners.append(callback)

    def __call_termination_listeners(self) -> None:
        """Like asyncpg, call the listeners once using the event loop and only after marking the connection closed."""
        for callback in self.__termination_listeners:
            asyncio.get_running_loop().call_soon(callback, self)
        self.__termination_listeners.clear()

    def lose(self) -> None:
        """Simulate the loss of the connection, e.g. because the database host closed or reset it."""
        self.__lost = True
        self.__call_termination_listeners()

    def break_silently(self, error: Exception) -> None:
        """
        Simulate a connection, that broke without the host closing or resetting it, e.g. because the cable was pulled.
        Nobody is told, but all queries fail from now on.
        """
        self.__error = error

    async def close(self, timeout: float | None = None):
        """Close the connection. Like asyncpg, drop it, if it cannot be closed."""
        self.closed = True
        self.close_timeout = timeout
        self.__call_termination_listeners()
        if self.__close_error is not None:
            raise self.__close_error

    def is_closed(self) -> bool:
        """Returns `True`, if the connection was closed or lost."""
        return self.closed or self.__lost

    async def execute(self, query: str, timeout: float | None = None) -> str:
        """Run the query, that checks the connection."""
        assert query == "SELECT 1"
        assert not self.is_closed()
        self.checks.append(timeout)
        if self.__error is not None:
            raise self.__error
        return "SELECT 1"

    async def fetchrow(self, query: str) -> dict[str, str | None] | None:
        """Return the current migration of the migration log, like the database."""
        assert query == "SELECT name FROM schema_migrations WHERE is_current"
        # A connection, that is `lost`, is lost after the check, while the consumer waits for events
        assert not self.closed
        self.schema_checks += 1
        if not self.__has_log:
            raise asyncpg.exceptions.UndefinedTableError('relation "schema_migrations" does not exist')
        return {"name": self.__schema}

    async def fetch(self, statement, times, uuids, sids, values):
        """Store a batch of rows or reject all of them. Returns the rows, that were skipped, like the database."""
        assert statement == POSTGRES_STMS["insert_data"]
        assert not self.closed
        if self.__lost:
            raise asyncpg.exceptions.InterfaceError("connection is closed")
        if self.__error is not None:
            raise self.__error
        rows = list(zip(times, uuids, sids, values))
        if any(value is None for value in values):
            raise asyncpg.exceptions.NotNullViolationError("null value")
        if any(not isinstance(value, (int, Decimal)) for value in values):
            # Raised by asyncpg, if a value cannot be converted to the type of the column
            raise asyncpg.exceptions.DataError("invalid input for query argument $4")
        self.batches.append(rows)
        skipped = []
        for index, (time, uuid, sid, _) in enumerate(rows, start=1):
            if uuid != UUID(SENSOR_UUID):
                skipped.append({"idx": index, "is_unknown": True})
            elif (time, uuid, sid) in self.stored:
                skipped.append({"idx": index, "is_unknown": False})
            else:
                self.stored.add((time, uuid, sid))
        return skipped


class FakeDatabase:  # pylint: disable=too-few-public-methods
    """
    A stand-in for the database server. Each connection attempt gets the next outcome, which is either a connection or
    an error to be raised.
    """

    def __init__(self, *outcomes: FakeConnection | Exception):
        self.__outcomes = list(outcomes)
        self.attempts: list[dict] = []

    async def connect(self, **kwargs) -> FakeConnection:
        """Replaces `asyncpg.connect()`."""
        self.attempts.append(kwargs)
        outcome = self.__outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome
