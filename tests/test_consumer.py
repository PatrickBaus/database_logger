"""
Tests for the database consumer, that writes the events to the database.
"""

# The tests share the fake database of this module
# pylint: disable=too-many-lines

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID

import asyncpg
import pytest

import database_logger
from database_logger import POSTGRES_STMS, DatabaseLogger
from schema_migrations import latest_migration
from tests.helpers import run_until
from typedefs import DatabaseParams

SENSOR_UUID = "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e"
# The configuration of the database like `DatabaseLogger.run()` creates it
DATABASE_CONFIG = DatabaseParams.model_validate(
    {"host": "database:5433", "username": "user", "password": "secret", "database": "sensors"}
)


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


def test_insert_events_falls_back_to_single_rows_on_invalid_values(caplog):
    """
    Test that the good rows are stored and the bad row is logged, if a value cannot be converted to a number.
    """
    conn = FakeConnection()
    events = [create_event(0), create_event(1, value="warm"), create_event(2)]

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


def test_insert_events_logs_unknown_sensors(caplog):
    """
    Test that the events of unknown sensors are logged with the debug level only.
    """
    conn = FakeConnection()
    events = [create_event(0), create_event(1, uuid="00000000-0000-0000-0000-000000000000")]

    with caplog.at_level(logging.DEBUG):
        # pylint: disable-next=protected-access
        asyncio.run(DatabaseLogger()._insert_events(conn, events))

    assert [(record.levelno, record.getMessage()) for record in caplog.records if record.name == "database_logger"] == [
        (logging.DEBUG, f"Storing event: ({events[0]})."),
        (logging.DEBUG, f"Data of an unknown or disabled sensor received ({events[1]}). Dropping it."),
    ]
    caplog.clear()
    with caplog.at_level(logging.INFO):
        # pylint: disable-next=protected-access
        asyncio.run(DatabaseLogger()._insert_events(conn, events[1:]))

    assert not caplog.records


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


def run_consumer(monkeypatch, database: FakeDatabase, events: list, **kwargs) -> None:
    """
    Run the consumer until it has worked off all events, then cancel it.
    """
    monkeypatch.setattr(asyncpg, "connect", database.connect)

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()
        for event in events:
            queue.put_nowait(event)
        # Reconnect without delay by default to keep the tests fast
        consumer = DatabaseLogger().mqtt_consumer(
            queue, DATABASE_CONFIG, "worker 0", **{"reconnect_interval": 0} | kwargs
        )
        await run_until(consumer, queue.join())

    asyncio.run(scenario())


def get_log(caplog) -> list[tuple[int, str]]:
    """Get the log level and the message of everything logged by the logger."""
    return [(record.levelno, record.getMessage()) for record in caplog.records if record.name == "database_logger"]


def test_consumer_writes_backlog_as_batch(monkeypatch, caplog):
    """
    Test that the consumer connects to the database and writes all events, that are waiting, in a single round trip.
    """
    conn = FakeConnection()
    database = FakeDatabase(conn)

    with caplog.at_level(logging.INFO):
        run_consumer(monkeypatch, database, [create_event(i) for i in range(10)])

    assert database.attempts == [
        {
            "user": "user",
            "password": "secret",
            "database": "sensors",
            "host": "database",
            "port": 5433,
            # Without it, a query to a host, that does not answer any more, never returns
            "command_timeout": 60,
            "timeout": 60,  # The same time limits connecting to it
        }
    ]
    assert conn.batches == [[create_row(i) for i in range(10)]]
    assert get_log(caplog) == [
        (logging.INFO, "Connecting consumer (worker 0) to database at 'database:5433'."),
        (logging.INFO, "Successfully connected consumer (worker 0) to database at 'database:5433'."),
    ]


LATEST = latest_migration()
MIGRATE_FORWARD = (
    "Run `python3 migrate.py forward` with the migration login, see 'Migrations of the sensor data database' in the"
    " README."
)


@pytest.mark.parametrize(
    ["conn", "reason"],
    [
        [
            FakeConnection(has_log=False),
            f"The database was not migrated yet, but this version of the logger needs the schema {LATEST}.",
        ],
        [  # Migrated back with `migrate.py back initial`
            FakeConnection(schema=None),
            f"The database was not migrated yet, but this version of the logger needs the schema {LATEST}.",
        ],
        [
            FakeConnection(schema="2026-01-01T000000Z_example"),
            f"The database is at the schema 2026-01-01T000000Z_example, but this version of the logger needs the newer"
            f" schema {LATEST}.",
        ],
    ],
)
def test_consumer_refuses_database_with_older_schema(conn, reason, monkeypatch, caplog):
    """
    Test that the consumer does not write to a database, that was not migrated to the schema of this version of the
    logger, but tells to migrate it, and retries. The events are written, once the database was migrated.
    """
    monkeypatch.setattr("schema_migrations.migration_names", lambda _path: ["2026-01-01T000000Z_example", LATEST])
    migrated = FakeConnection()

    run_consumer(monkeypatch, FakeDatabase(conn, migrated), [create_event(0)])

    assert not conn.batches and conn.closed
    assert migrated.batches == [[create_row(0)]]
    assert get_log(caplog) == [
        (
            logging.ERROR,
            f"Refusing to write to the database 'sensors' at 'database:5433'. {reason} {MIGRATE_FORWARD} Retrying.",
        )
    ]


def test_consumer_refuses_database_with_newer_schema(monkeypatch, caplog):
    """
    Test that the consumer does not write to a database, that was migrated by a newer version of the logger, but tells
    to update the logger.
    """
    conn = FakeConnection(schema="2999-01-01T000000Z_unknown")

    run_consumer(monkeypatch, FakeDatabase(conn, FakeConnection()), [create_event(0)])

    assert not conn.batches
    assert get_log(caplog) == [
        (
            logging.ERROR,
            "Refusing to write to the database 'sensors' at 'database:5433'. The database was migrated to the schema"
            f" 2999-01-01T000000Z_unknown, which is unknown to this version of the logger. It needs {LATEST}. The"
            " database was probably migrated by a newer version. Update the logger. Retrying.",
        )
    ]


def test_consumer_checks_schema_after_each_reconnect(monkeypatch):
    """Test that the schema is checked on each connection, before writing to it."""
    first = FakeConnection(lost=True)
    second = FakeConnection()

    run_consumer(monkeypatch, FakeDatabase(first, second), [create_event(0)])

    assert (first.schema_checks, second.schema_checks) == (1, 1)
    assert second.batches == [[create_row(0)]]


def test_consumer_limits_batch_size(monkeypatch):
    """
    Test that a backlog, that is larger than the maximum batch size, is split up.
    """
    conn = FakeConnection()

    run_consumer(monkeypatch, FakeDatabase(conn), [create_event(i) for i in range(5)], max_batch_size=2)

    assert conn.batches == [[create_row(0), create_row(1)], [create_row(2), create_row(3)], [create_row(4)]]


def test_consumer_writes_events_as_they_arrive(monkeypatch):
    """
    Test that the consumer does not wait for a batch to fill up, but writes an event as soon as it arrives.
    """
    conn = FakeConnection()
    monkeypatch.setattr(asyncpg, "connect", FakeDatabase(conn).connect)

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()

        async def publish_events():
            for index in range(3):
                queue.put_nowait(create_event(index))
                await queue.join()  # The event must be stored without any other event being published

        await run_until(DatabaseLogger().mqtt_consumer(queue, DATABASE_CONFIG, "worker 0"), publish_events())

    asyncio.run(scenario())

    assert conn.batches == [[create_row(0)], [create_row(1)], [create_row(2)]]


def test_consumer_closes_connection_when_cancelled(monkeypatch):
    """
    Test that the connection to the database is closed, if the consumer is cancelled by the shutdown of the logger.
    """
    conn = FakeConnection()

    run_consumer(monkeypatch, FakeDatabase(conn), [create_event(0)])

    assert conn.closed


@pytest.mark.parametrize(
    ["error", "message"],
    [
        [
            asyncpg.exceptions.CannotConnectNowError("the database system is starting up"),
            "Database connection (database:5433) error: the database system is starting up. Retrying.",
        ],
        [
            asyncpg.exceptions.InvalidPasswordError('password authentication failed for user "user"'),
            'Database connection (database:5433) error: password authentication failed for user "user". Retrying.',
        ],
        [  # asyncpg raises an `InterfaceError`, if it cannot complete the authentication requested by the database
            asyncpg.exceptions.InterfaceError(
                "could not verify server signature for SCRAM authentication: scram-sha-256"
            ),
            "Database connection (database:5433) error: could not verify server signature for SCRAM authentication: "
            "scram-sha-256. Retrying.",
        ],
        [
            asyncpg.exceptions.InternalClientError("unexpected message"),
            "Database connection (database:5433) error: unexpected message. Retrying.",
        ],
        [
            ConnectionRefusedError(111, "Connect call failed"),
            "Connection refused by database host (database:5433). Retrying.",
        ],
        [  # The connection is dropped right after it was accepted
            ConnectionResetError(104, "Connection reset by peer"),
            "Connection reset by database host (database:5433). Retrying.",
        ],
        [  # The connection is closed while asyncpg asks for an encrypted connection, e.g. by a proxy without a backend
            ConnectionError("unexpected connection_lost() call"),
            "Connection closed by database host (database:5433). Retrying.",
        ],
        [  # The host answers the request for an encrypted connection, but it is not a PostgreSQL server
            ConnectionError('PostgreSQL server at "database:5433" rejected SSL upgrade'),
            'Socket error on the connection to the database (database:5433): PostgreSQL server at "database:5433" '
            "rejected SSL upgrade. Retrying.",
        ],
        [  # The connection is dropped later during the handshake
            asyncpg.exceptions.ConnectionDoesNotExistError("connection was closed in the middle of operation"),
            "Connection to database host (database:5433) lost. Reconnecting.",
        ],
        [
            OSError(113, "No route to host"),
            "Socket error on the connection to the database (database:5433): [Errno 113] No route to host. Retrying.",
        ],
        [
            # asyncpg raises the `TimeoutError` without a message, if the host does not answer within its timeout
            TimeoutError(),
            "Connection to database host (database:5433) timed out. Retrying.",
        ],
    ],
)
def test_consumer_retries_to_connect(error, message, monkeypatch, caplog):
    """
    Test that the consumer logs the error and tries again, if it cannot connect to the database.
    """
    conn = FakeConnection()
    database = FakeDatabase(error, conn)

    run_consumer(monkeypatch, database, [create_event(0)])

    assert len(database.attempts) == 2
    assert conn.batches == [[create_row(0)]]
    assert get_log(caplog) == [(logging.ERROR, message)]


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.exceptions.InterfaceError("connection is closed"),
        asyncpg.exceptions.ConnectionDoesNotExistError("connection was closed in the middle of operation"),
        OSError(110, "Connection timed out"),
    ],
)
def test_consumer_keeps_events_when_connection_is_lost(error, monkeypatch, caplog):
    """
    Test that the events are neither lost nor acknowledged, if the connection is lost while they are written. They must
    be written again using the next connection.
    """
    broken_conn = FakeConnection(error=error)
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)

    run_consumer(monkeypatch, database, [create_event(i) for i in range(3)])

    assert broken_conn.closed
    assert not broken_conn.batches
    assert conn.batches == [[create_row(i) for i in range(3)]]
    assert [record.levelno for record in caplog.records] == [logging.ERROR]


def lost_connection(cause: BaseException | None = None) -> asyncpg.exceptions.ConnectionDoesNotExistError:
    """
    Create the exception asyncpg raises from a query, if the connection is lost before the query is done. asyncpg
    appends the error, that the database sent before it closed the connection, to the message and chains it.
    """
    message = "connection was closed in the middle of operation"
    if isinstance(cause, asyncpg.exceptions.PostgresError):
        message += f": {cause}"
    error = asyncpg.exceptions.ConnectionDoesNotExistError(message)
    error.__cause__ = cause
    return error


@pytest.mark.parametrize(
    ["error", "message"],
    [
        [  # The database host closed the connection
            lost_connection(),
            "Connection to database host (database:5433) lost. Reconnecting.",
        ],
        [  # The database host reset the connection
            lost_connection(ConnectionResetError(104, "Connection reset by peer")),
            "Connection to database host (database:5433) lost. Reconnecting.",
        ],
        [  # The database was shut down or the connection was terminated by an administrator
            lost_connection(
                asyncpg.exceptions.AdminShutdownError("terminating connection due to administrator command")
            ),
            "Connection to database host (database:5433) lost: terminating connection due to administrator command. "
            "Reconnecting.",
        ],
    ],
)
def test_consumer_reports_lost_connection(error, message, monkeypatch, caplog):
    """
    Test that a connection, that is lost while writing, is reported as lost using a single line. asyncpg does not raise
    the error of the socket, but a `ConnectionDoesNotExistError`, which is a `PostgresError`. It must not be reported
    like an error of the database. The events are written again using the next connection.
    """
    broken_conn = FakeConnection(error=error)
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)

    run_consumer(monkeypatch, database, [create_event(i) for i in range(3)])

    assert broken_conn.closed
    assert conn.batches == [[create_row(i) for i in range(3)]]
    assert get_log(caplog) == [(logging.ERROR, message)]
    assert caplog.records[0].exc_info is None


@pytest.mark.parametrize("state", [11, 12])  # The first query on a connection is prepared (11), later ones are not
def test_consumer_reports_connection_closed_by_database_before_writing(state, monkeypatch, caplog):
    """
    Test that a connection, that the database closes while it is idle, is reported as lost, if the next event is written
    before the socket is closed. The database sends an error first, e.g. when the connection is terminated by an
    administrator, which asyncpg does not expect, so it rejects the query with an `InternalClientError`, that only
    tells the state of its protocol. The events are written again using the next connection.
    """
    error = asyncpg.exceptions.InternalClientError(
        f"cannot switch to state {state}; another operation (2) is in progress"
    )
    broken_conn = FakeConnection(error=error)
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)

    run_consumer(monkeypatch, database, [create_event(i) for i in range(3)])

    assert broken_conn.closed
    assert conn.batches == [[create_row(i) for i in range(3)]]
    assert get_log(caplog) == [(logging.ERROR, "Connection to database host (database:5433) lost. Reconnecting.")]
    assert caplog.records[0].exc_info is None


@pytest.mark.parametrize(
    "message",
    [
        'cannot switch to state 12; protocol is in the "failed" state',
        "cannot switch to state 12; another operation (16) is in progress",
        "unknown error in protocol implementation",
    ],
)
def test_consumer_reports_other_internal_errors_of_asyncpg(message, monkeypatch, caplog):
    """
    Test that other internal errors of asyncpg are not reported as a lost connection, but with their message. The events
    are written again using the next connection.
    """
    broken_conn = FakeConnection(error=asyncpg.exceptions.InternalClientError(message))
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)

    run_consumer(monkeypatch, database, [create_event(i) for i in range(3)])

    assert broken_conn.closed
    assert conn.batches == [[create_row(i) for i in range(3)]]
    assert get_log(caplog) == [(logging.ERROR, f"Database connection (database:5433) error: {message}. Retrying.")]


class LostReplyConnection(FakeConnection):
    """
    A connection, that is lost after the database has stored the rows, but before its reply arrives.
    """

    def __init__(self, reply_error: Exception):
        super().__init__()
        self.__reply_error = reply_error

    async def fetch(self, statement, times, uuids, sids, values):
        """Store the rows, then raise the error of a lost connection or a timeout instead of returning the reply."""
        await super().fetch(statement, times, uuids, sids, values)
        raise self.__reply_error


@pytest.mark.parametrize("error", [lost_connection(), TimeoutError()])
def test_consumer_does_not_report_its_own_retry_as_duplicates(error, monkeypatch, caplog):
    """
    Test that the events are not reported as duplicates of the sender, if the database has stored them, but the
    connection was lost before the reply arrived. The batch is written again using the next connection and the database
    skips the events it already has. These are only logged with the debug level, while the events, that are received
    later, are treated as usual.
    """
    broken_conn = LostReplyConnection(error)
    conn = FakeConnection()
    conn.stored = broken_conn.stored  # Both connections write to the same database
    database = FakeDatabase(broken_conn, conn)
    monkeypatch.setattr(asyncpg, "connect", database.connect)
    events = [create_event(i) for i in range(3)]

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()

        async def publish_events():
            for event in events:
                queue.put_nowait(event)
            await queue.join()
            # The batch, that was interrupted, is done. A duplicate, that is received now, is a duplicate of the sender.
            queue.put_nowait(events[0])
            await queue.join()

        consumer = DatabaseLogger().mqtt_consumer(queue, DATABASE_CONFIG, "worker 0", reconnect_interval=0)
        await run_until(consumer, publish_events())

    with caplog.at_level(logging.DEBUG):
        asyncio.run(scenario())

    assert broken_conn.batches == [[create_row(i) for i in range(3)]]
    assert conn.batches == [[create_row(i) for i in range(3)], [create_row(0)]]
    assert len(conn.stored) == 3
    assert [entry for entry in get_log(caplog) if entry[0] != logging.INFO][1:] == [
        *(
            (logging.DEBUG, f"Data already stored, probably by the write that was interrupted ({event}). Dropping it.")
            for event in events
        ),
        (logging.WARNING, f"Duplicate data received ({events[0]}). Dropping it."),
    ]


def test_consumer_reports_connection_lost_while_idle(monkeypatch, caplog):
    """
    Test that a connection, that was lost while the consumer was waiting for events, is reported as lost. asyncpg only
    marks such a connection as closed and rejects the next query with an `InterfaceError`. The events are written using
    the next connection.
    """
    broken_conn = FakeConnection(lost=True)
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)

    run_consumer(monkeypatch, database, [create_event(i) for i in range(3)])

    assert broken_conn.closed
    assert conn.batches == [[create_row(i) for i in range(3)]]
    assert get_log(caplog) == [(logging.ERROR, "Connection to database host (database:5433) lost. Reconnecting.")]


async def wait_for_attempts(database: FakeDatabase, attempts: int) -> None:
    """Wait until the consumer has tried to connect to the database the given number of times."""
    while len(database.attempts) < attempts:
        await asyncio.sleep(0)


def test_consumer_notices_connection_lost_while_idle(monkeypatch, caplog):
    """
    Test that a connection, that is lost while the consumer is waiting for events, is reported and replaced right away
    and not only when the next event arrives, which might take hours.
    """
    broken_conn = FakeConnection()
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)
    monkeypatch.setattr(asyncpg, "connect", database.connect)

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()

        async def lose_connection():
            queue.put_nowait(create_event(0))
            await queue.join()  # The consumer is connected and waits for the next event
            broken_conn.lose()
            await wait_for_attempts(database, 2)  # There is no event, that triggers the reconnect
            assert get_log(caplog) == [
                (logging.ERROR, "Connection to database host (database:5433) lost. Reconnecting.")
            ]
            queue.put_nowait(create_event(1))
            await queue.join()

        consumer = DatabaseLogger().mqtt_consumer(queue, DATABASE_CONFIG, "worker 0", reconnect_interval=0)
        await run_until(consumer, lose_connection())

    asyncio.run(scenario())

    assert broken_conn.closed
    assert broken_conn.batches == [[create_row(0)]]
    assert conn.batches == [[create_row(1)]]
    assert get_log(caplog) == [(logging.ERROR, "Connection to database host (database:5433) lost. Reconnecting.")]


def test_consumer_keeps_event_arriving_with_connection_loss(monkeypatch, caplog):
    """
    Test that an event, which arrives at the very moment the connection is lost while the consumer is idle, is neither
    lost nor written twice. This is tested with the event arriving just before and just after the connection is lost.
    """
    connections = [FakeConnection() for _ in range(3)]
    database = FakeDatabase(*connections)
    monkeypatch.setattr(asyncpg, "connect", database.connect)

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()

        async def lose_connection():
            queue.put_nowait(create_event(0))
            await queue.join()  # The consumer is connected and waits for the next event
            queue.put_nowait(create_event(1))
            connections[0].lose()
            await queue.join()
            connections[1].lose()
            queue.put_nowait(create_event(2))
            await queue.join()

        consumer = DatabaseLogger().mqtt_consumer(queue, DATABASE_CONFIG, "worker 0", reconnect_interval=0)
        await run_until(consumer, lose_connection())

    asyncio.run(scenario())

    assert [conn.batches for conn in connections] == [[[create_row(0)]], [[create_row(1)]], [[create_row(2)]]]
    assert get_log(caplog) == [
        (logging.ERROR, "Connection to database host (database:5433) lost. Reconnecting."),
        (logging.ERROR, "Connection to database host (database:5433) lost. Reconnecting."),
    ]


@pytest.mark.parametrize(
    ["error", "message"],
    [
        # The host does not answer any more, e.g. because it was powered off
        [TimeoutError(), "Connection to database host (database:5433) timed out. Retrying."],
        # The check provokes the answer, that the connection is gone, e.g. from a firewall, that forgot the connection
        [lost_connection(ConnectionResetError()), "Connection to database host (database:5433) lost. Reconnecting."],
    ],
)
def test_consumer_notices_connection_broken_silently_while_idle(error, message, monkeypatch, caplog):
    """
    Test that a connection, that breaks while the consumer is waiting for events without the host closing it, is found
    by checking the connection every now and then. Neither asyncpg nor the operating system (by default) notice it, so
    it would otherwise only be found when the next event arrives. Closing such a connection times out as well, which
    must not be reported on top.
    """
    broken_conn = FakeConnection(close_error=TimeoutError())
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)
    monkeypatch.setattr(asyncpg, "connect", database.connect)
    monkeypatch.setattr(database_logger, "IDLE_CHECK_INTERVAL", 0.001)

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()

        async def break_connection():
            queue.put_nowait(create_event(0))
            await queue.join()  # The consumer is connected and waits for the next event
            while not broken_conn.checks:  # A connection, that works, passes the check
                await asyncio.sleep(0.001)
            assert not get_log(caplog)
            broken_conn.break_silently(error)
            await wait_for_attempts(database, 2)  # There is no event, that triggers the reconnect
            assert get_log(caplog) == [(logging.ERROR, message)]
            queue.put_nowait(create_event(1))
            await queue.join()

        consumer = DatabaseLogger().mqtt_consumer(queue, DATABASE_CONFIG, "worker 0", reconnect_interval=0)
        await run_until(consumer, break_connection())

    asyncio.run(scenario())

    assert broken_conn.closed
    assert broken_conn.close_timeout == database_logger.DATABASE_CLOSE_TIMEOUT
    assert set(broken_conn.checks) == {database_logger.IDLE_CHECK_TIMEOUT}
    assert broken_conn.batches == [[create_row(0)]]
    assert conn.batches == [[create_row(1)]]
    assert get_log(caplog) == [(logging.ERROR, message)]


def test_consumer_does_not_check_connection_while_busy(monkeypatch):
    """
    Test that the connection is only checked, if there are no events for some time. A write tests the connection, too.
    """
    conn = FakeConnection()

    run_consumer(monkeypatch, FakeDatabase(conn), [create_event(i) for i in range(3)], max_batch_size=1)

    assert len(conn.batches) == 3
    assert not conn.checks


def test_consumer_loses_no_event_to_the_check_of_the_connection(monkeypatch, caplog):
    """
    Test that every event is written exactly once, although the consumers keep interrupting their wait for events to
    check the connection.
    """
    conn = FakeConnection()
    database = FakeDatabase(conn, conn)
    monkeypatch.setattr(asyncpg, "connect", database.connect)
    monkeypatch.setattr(database_logger, "IDLE_CHECK_INTERVAL", 0)  # Stop waiting at once

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()
        logger = DatabaseLogger()

        async def consumers():
            async with asyncio.TaskGroup() as task_group:
                for index in range(2):
                    task_group.create_task(
                        logger.mqtt_consumer(queue, DATABASE_CONFIG, f"worker {index}", reconnect_interval=0)
                    )

        async def publish_events():
            for index in range(200):
                queue.put_nowait(create_event(index))
                await asyncio.sleep(0)
            await queue.join()

        await run_until(consumers(), publish_events())

    asyncio.run(scenario())

    assert conn.checks
    assert sorted(row for batch in conn.batches for row in batch) == [create_row(i) for i in range(200)]
    assert not get_log(caplog)


def test_consumer_stops_when_cancelled_with_a_broken_connection(monkeypatch, caplog):
    """
    Test that the consumer stops, when the logger is shut down while the database host does not answer any more. Closing
    the connection times out then, which must neither be reported nor replace the cancellation.
    """
    conn = FakeConnection(close_error=TimeoutError())

    run_consumer(monkeypatch, FakeDatabase(conn), [create_event(0)])  # Fails, if the consumer is not cancelled

    assert conn.closed
    assert not get_log(caplog)


def test_consumer_leaves_events_to_other_consumers_when_connection_is_lost(monkeypatch, caplog):
    """
    Test that a consumer, that lost its connection while idle and cannot reconnect, does not take an event from the
    queue. The event must be written by another consumer sharing the queue.
    """
    broken_conn = FakeConnection()
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)
    monkeypatch.setattr(asyncpg, "connect", database.connect)

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()
        logger = DatabaseLogger()

        async def consumers():
            async with asyncio.TaskGroup() as task_group:
                for index in range(2):
                    # A consumer, that lost its connection, waits for an hour before it reconnects
                    task_group.create_task(
                        logger.mqtt_consumer(queue, DATABASE_CONFIG, f"worker {index}", reconnect_interval=3600)
                    )

        async def lose_connection():
            await wait_for_attempts(database, 2)
            await asyncio.sleep(0)  # Both consumers are connected and wait for events
            broken_conn.lose()
            while not get_log(caplog):  # Wait until the consumer has noticed, that the connection is lost
                await asyncio.sleep(0)
            queue.put_nowait(create_event(0))
            await queue.join()

        await run_until(consumers(), lose_connection())

    asyncio.run(scenario())

    assert not broken_conn.batches
    assert conn.batches == [[create_row(0)]]


@pytest.mark.parametrize("lose_connection", [False, True])
def test_consumer_leaves_no_task_behind(lose_connection, monkeypatch):
    """
    Test that the consumer does not leave a task behind, that waits for the next event, neither after it was cancelled
    while idle nor after a reconnect.
    """
    connections = [FakeConnection(), FakeConnection()]
    database = FakeDatabase(*connections)
    monkeypatch.setattr(asyncpg, "connect", database.connect)

    async def scenario() -> set[asyncio.Task]:
        queue: asyncio.Queue = asyncio.Queue()

        async def wait_until_idle():
            queue.put_nowait(create_event(0))
            await queue.join()
            if lose_connection:
                connections[0].lose()
                await wait_for_attempts(database, 2)
            await asyncio.sleep(0)

        consumer = DatabaseLogger().mqtt_consumer(queue, DATABASE_CONFIG, "worker 0", reconnect_interval=0)
        await run_until(consumer, wait_until_idle())
        await asyncio.sleep(0)  # A task, that was cancelled, is done after the next iteration of the event loop
        assert queue.empty()
        queue.put_nowait(create_event(1))  # Nobody must be waiting for this event
        await asyncio.sleep(0)
        assert queue.qsize() == 1
        return asyncio.all_tasks() - {asyncio.current_task()}

    assert not asyncio.run(scenario())
    assert connections[int(lose_connection)].closed


def test_consumer_reports_timeout_while_writing(monkeypatch, caplog):
    """
    Test that a timeout, that is raised while writing to an established connection, is reported as a timeout and not as
    an error while connecting. asyncpg reports a lost connection as a `ConnectionDoesNotExistError`, so the only
    `OSError` it raises from a query is the `TimeoutError` of a query, that ran into its timeout. It does not have a
    message, so there is no reason to report other than the timeout itself.
    """
    broken_conn = FakeConnection(error=TimeoutError())
    conn = FakeConnection()
    database = FakeDatabase(broken_conn, conn)

    with caplog.at_level(logging.INFO):
        run_consumer(monkeypatch, database, [create_event(i) for i in range(3)])

    assert broken_conn.closed
    assert conn.batches == [[create_row(i) for i in range(3)]]  # The batch, that was interrupted, is written again
    log = get_log(caplog)
    assert [level for level, _ in log] == [logging.INFO, logging.INFO, logging.ERROR, logging.INFO, logging.INFO]
    # The error is logged after the connection was reported as established, so it must not blame the connection attempt
    assert log[1] == (logging.INFO, "Successfully connected consumer (worker 0) to database at 'database:5433'.")
    assert log[2] == (logging.ERROR, "Connection to database host (database:5433) timed out. Retrying.")


def test_consumer_delays_reconnect(monkeypatch, caplog, sleep_delays):
    """
    Test that the consumer waits for the reconnect interval before it tries to connect again.
    """
    conn = FakeConnection()
    database = FakeDatabase(ConnectionRefusedError(), ConnectionRefusedError(), conn)

    with caplog.at_level(logging.INFO):
        run_consumer(monkeypatch, database, [create_event(0)], reconnect_interval=3)

    assert conn.batches == [[create_row(0)]]
    # The first connection attempt is made immediately, the others after the reconnect interval
    assert sleep_delays[0] == 0
    assert sleep_delays[1:] == pytest.approx([3, 3], abs=0.5)
    assert get_log(caplog) == [
        (logging.INFO, "Connecting consumer (worker 0) to database at 'database:5433'."),
        (logging.ERROR, "Connection refused by database host (database:5433). Retrying."),
        (logging.INFO, "Delaying reconnect of 'worker 0' by 3 s."),
        (logging.INFO, "Connecting consumer (worker 0) to database at 'database:5433'."),
        (logging.ERROR, "Connection refused by database host (database:5433). Retrying."),
        (logging.INFO, "Delaying reconnect of 'worker 0' by 3 s."),
        (logging.INFO, "Connecting consumer (worker 0) to database at 'database:5433'."),
        (logging.INFO, "Successfully connected consumer (worker 0) to database at 'database:5433'."),
    ]


def test_consumer_does_not_log_short_delays(monkeypatch, caplog, sleep_delays):
    """
    Test that a delay of less than half a second is not logged, because it would be shown as a delay of 0 s.
    """
    conn = FakeConnection()

    with caplog.at_level(logging.INFO):
        run_consumer(
            monkeypatch, FakeDatabase(ConnectionRefusedError(), conn), [create_event(0)], reconnect_interval=0.4
        )

    assert sleep_delays[1:] == pytest.approx([0.4], abs=0.2)
    assert not [message for _, message in get_log(caplog) if message.startswith("Delaying")]


def test_database_connector(monkeypatch):
    """
    Test that the context manager connects to the database and closes the connection, even if there is an error.
    """
    connections = [FakeConnection(), FakeConnection()]
    database = FakeDatabase(*connections)
    monkeypatch.setattr(asyncpg, "connect", database.connect)

    async def scenario() -> None:
        connector = DatabaseLogger().database_connector
        async with connector("database", 5432, "user", "secret", "sensors", timeout=10) as conn:
            assert conn is connections[0]
            assert not conn.closed
        with pytest.raises(RuntimeError):
            async with connector("database", 5432, "user", "secret", "sensors"):
                raise RuntimeError("test")

    asyncio.run(scenario())

    assert database.attempts[0] == {
        "user": "user",
        "password": "secret",
        "database": "sensors",
        "host": "database",
        "port": 5432,
        "timeout": 10,
    }
    assert [conn.closed for conn in connections] == [True, True]
