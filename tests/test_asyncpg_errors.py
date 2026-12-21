"""
Tests, that make asyncpg itself raise the errors, which the consumer can only tell apart by their message. The other
tests of the consumer replace asyncpg with a fake, that raises those messages as they are today. Should asyncpg ever
reword them, these tests fail, because the consumer reports the generic error again.

There is no database needed. The errors are raised before a query reaches the database, so a few bytes of the PostgreSQL
protocol sent by a local TCP server are enough.
"""

import asyncio
import logging
import struct
from collections.abc import Awaitable, Callable

import database_logger
from database_logger import DatabaseLogger
from tests.helpers import run_until
from typedefs import DEFAULT_DATABASE_COMMAND_TIMEOUT, DatabaseParams

# Sent by asyncpg instead of the startup message to ask for an encrypted connection
SSL_REQUEST = struct.pack("!II", 8, 80877103)

ConnectionHandler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


def message(kind: bytes, body: bytes) -> bytes:
    """Create a message of the PostgreSQL protocol: The type, the length including itself and the body."""
    return kind + struct.pack("!I", len(body) + 4) + body


async def close_instead_of_answering(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """
    A host, that closes the connection, when asked for an encrypted connection, like a proxy, that cannot reach the
    database.
    """
    await reader.readexactly(len(SSL_REQUEST))
    writer.close()


async def never_answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """
    A host, that accepts the connection, but never answers, like a database, that hangs, or a firewall, that drops all
    packets after the connection was made.
    """
    try:
        await reader.read()  # Keep the socket open until asyncpg gives up
    finally:
        writer.close()


async def terminate_idle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """
    A database, that accepts the connection and terminates it right away, but is slow to close the socket. The error is
    sent along with the end of the handshake, so asyncpg has read it, before the consumer can send its first query.
    """
    try:
        assert await reader.readexactly(len(SSL_REQUEST)) == SSL_REQUEST
        writer.write(b"N")  # No encryption
        (length,) = struct.unpack("!I", await reader.readexactly(4))
        await reader.readexactly(length - 4)  # The startup message
        writer.write(
            message(b"R", struct.pack("!I", 0))  # Authentication successful
            + message(b"S", b"server_version\x0016.0\x00")
            + message(b"S", b"client_encoding\x00UTF8\x00")
            + message(b"K", struct.pack("!II", 1, 2))  # The key to cancel a query
            + message(b"Z", b"I")  # Ready for a query
            + message(
                b"E", b"SFATAL\x00VFATAL\x00C57P01\x00Mterminating connection due to administrator command\x00\x00"
            )
        )
        await writer.drain()
        await reader.read()  # Keep the socket open until asyncpg gives up
    finally:
        writer.close()


def get_first_error(
    caplog,
    handler: ConnectionHandler,
    has_event: bool = True,
    command_timeout: float = DEFAULT_DATABASE_COMMAND_TIMEOUT,
) -> str:
    """
    Run the consumer against a local TCP server, until it has logged an error.

    Parameters
    ----------
    caplog
        The pytest fixture, that captures the log.
    handler: Callable
        Called with the stream reader and the stream writer of each connection made by asyncpg.
    has_event: bool, default=True
        If set, there is an event for the consumer to write. Otherwise, it is idle.
    command_timeout: float, default=60
        The time in seconds the database has to answer.

    Returns
    -------
    str
        The first error logged by the consumer. The port of the server is replaced by the word `port`.
    """

    def get_errors() -> list[str]:
        return [
            record.getMessage()
            for record in caplog.records
            if record.name == "database_logger" and record.levelno >= logging.ERROR
        ]

    async def wait_for_error() -> None:
        while not get_errors():
            await asyncio.sleep(0.01)

    async def scenario() -> int:
        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        database_config = DatabaseParams.model_validate(
            {
                "host": f"127.0.0.1:{port}",
                "username": "user",
                "password": "secret",
                "database": "sensors",
                "command_timeout": command_timeout,
            }
        )
        queue: asyncio.Queue = asyncio.Queue()
        if has_event:
            queue.put_nowait(
                {"timestamp": 1700000000, "uuid": "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e", "sid": 0, "value": 1}
            )
        try:
            consumer = DatabaseLogger().mqtt_consumer(queue, database_config, "worker 0", reconnect_interval=0)
            await run_until(consumer, wait_for_error())
        finally:
            server.close()
        return port

    port = asyncio.run(scenario())
    return get_errors()[0].replace(f":{port})", ":port)")


def test_asyncpg_error_of_connection_closed_by_host(caplog):
    """
    Test that asyncpg still raises the error, by which the consumer recognizes a host, that closes the connection
    instead of answering.
    """
    error = get_first_error(caplog, close_instead_of_answering)

    assert error == "Connection closed by database host (127.0.0.1:port). Retrying."


async def skip_schema_check(_conn) -> None:
    """Replaces the check of the schema, so that writing or checking the connection is the first query."""


def test_asyncpg_error_of_connection_closed_by_database_before_checking_the_schema(caplog):
    """
    Test that asyncpg still raises the error, by which the consumer recognizes a connection, that the database closed
    right after it was opened, when checking the schema version.
    """
    error = get_first_error(caplog, terminate_idle_connection)

    assert error == "Connection to database host (127.0.0.1:port) lost. Reconnecting."


def test_asyncpg_error_of_connection_closed_by_database_before_writing(caplog, monkeypatch):
    """
    Test that asyncpg still raises the error, by which the consumer recognizes a connection, that the database closed
    while it was idle, when writing the next event.
    """
    monkeypatch.setattr(database_logger, "check_schema", skip_schema_check)

    error = get_first_error(caplog, terminate_idle_connection)

    assert error == "Connection to database host (127.0.0.1:port) lost. Reconnecting."


def test_asyncpg_error_of_connection_closed_by_database_before_checking(caplog, monkeypatch):
    """
    Test that asyncpg still raises the error, by which the consumer recognizes a connection, that the database closed
    while it was idle, when checking the connection.
    """
    monkeypatch.setattr(database_logger, "IDLE_CHECK_INTERVAL", 0)  # Check at once
    monkeypatch.setattr(database_logger, "check_schema", skip_schema_check)

    error = get_first_error(caplog, terminate_idle_connection, has_event=False)

    assert error == "Connection to database host (127.0.0.1:port) lost. Reconnecting."


def test_asyncpg_timeout_of_connecting(caplog):
    """
    Test that asyncpg gives up connecting to a host, that does not answer, after the time the database has to answer a
    query. Without it, asyncpg waits for 60 seconds, which is longer than the test may take.
    """
    error = get_first_error(caplog, never_answer, command_timeout=0.1)

    assert error == "Connection to database host (127.0.0.1:port) timed out. Retrying."
