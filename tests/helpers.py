"""
Helper functions shared by the tests.
"""

import asyncio
from collections.abc import Awaitable, Callable, Coroutine, Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import asyncpg
import pytest

# No test takes anywhere near this long. It only stops a broken test from blocking forever.
TEST_TIMEOUT = 5


async def run_until(worker: Coroutine[Any, Any, None], condition: Awaitable[Any]) -> None:
    """
    Run a worker, that never returns on its own, until the condition is met. Then cancel the worker like the shutdown of
    the logger does.

    Parameters
    ----------
    worker: Coroutine
        The producer or consumer to run.
    condition: Awaitable
        The worker is cancelled as soon as this is done.
    """
    worker_task = asyncio.ensure_future(worker)
    condition_task = asyncio.ensure_future(condition)
    await asyncio.wait({worker_task, condition_task}, timeout=TEST_TIMEOUT, return_when=asyncio.FIRST_COMPLETED)
    try:
        if worker_task.done():
            worker_task.result()  # Raises the error, that stopped the worker
            pytest.fail("The worker returned, although it must run forever.")
        assert condition_task.done(), "The worker did not get its work done in time."
    finally:
        condition_task.cancel()
        worker_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker_task


# ----------------------------------------------------------------------------------------------------------------------
# Databases of the tests against a real PostgreSQL, see tests/conftest.py
# ----------------------------------------------------------------------------------------------------------------------

POSTGRES_TIMEOUT = 10  # in s


def with_database(uri: str, database: str) -> str:
    """Return the URI with the database replaced."""
    return urlunsplit(urlsplit(uri)._replace(path=f"/{database}"))


def with_login(uri: str, user: str, password: str) -> str:
    """Return the URI with the login replaced."""
    parts = urlsplit(uri)
    return urlunsplit(parts._replace(netloc=f"{user}:{password}@{parts.hostname}:{parts.port}"))


@contextmanager
def temporary_database(postgres_uri: str, timescaledb: bool) -> Iterator[str]:
    """
    Create an empty database with a unique name, with or without the TimescaleDB extension, and drop it afterwards.

    Parameters
    ----------
    postgres_uri: str
        The URI of the server, with a user, that may create databases
    timescaledb: bool
        Install the TimescaleDB extension in the database

    Yields
    ------
    str
        The URI of the database
    """
    name = f"kraken_test_{uuid4().hex}"
    uri = with_database(postgres_uri, name)

    async def create() -> None:
        conn = await asyncpg.connect(postgres_uri, timeout=POSTGRES_TIMEOUT)
        try:
            # From template0: the TimescaleDB image installs the extension in template1, so a database copied from it
            # would always have TimescaleDB
            await conn.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')
        finally:
            await conn.close()
        if timescaledb:
            await execute(uri, "CREATE EXTENSION IF NOT EXISTS timescaledb")

    async def drop() -> None:
        conn = await asyncpg.connect(postgres_uri, timeout=POSTGRES_TIMEOUT)
        try:
            # FORCE: a test, that failed, may have left a connection open
            await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            await conn.close()

    asyncio.run(create())
    try:
        yield uri
    finally:
        asyncio.run(drop())


async def execute(uri: str, statements: str) -> None:
    """Run the SQL statements on the database using a connection of their own."""
    conn = await asyncpg.connect(uri, timeout=POSTGRES_TIMEOUT)
    try:
        await conn.execute(statements)
    finally:
        await conn.close()


def run_sql(uri: str, statements: str) -> None:
    """Run the SQL statements on the database, outside of an event loop."""
    asyncio.run(execute(uri, statements))


def run_with_connection(uri: str, scenario: Callable[[asyncpg.Connection], Awaitable[Any]]) -> Any:
    """Run the scenario with a connection to the database, outside of an event loop, and return its result."""

    async def connect_and_run() -> Any:
        conn = await asyncpg.connect(uri, timeout=POSTGRES_TIMEOUT)
        try:
            return await scenario(conn)
        finally:
            await conn.close()

    return asyncio.run(connect_and_run())
