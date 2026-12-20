"""
Fixtures shared by the tests.
"""

import asyncio
import os
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import asyncpg
import pytest


@pytest.fixture(name="sleep_delays")
def fixture_sleep_delays(monkeypatch) -> list[float]:
    """
    Replace `asyncio.sleep()`, so that the tests do not have to wait for the reconnect interval. The delays requested
    are returned as a list instead.
    """
    delays: list[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)
        await real_sleep(0)  # Still hand over to the event loop

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    return delays


# ----------------------------------------------------------------------------------------------------------------------
# A real PostgreSQL with TimescaleDB for the tests, that the fake connections cannot run, e.g. of the SQL statements of
# the logger. The tests, that use these fixtures, are marked with @pytest.mark.postgres. See "Tests" in the README.
# ----------------------------------------------------------------------------------------------------------------------

# The URI of a PostgreSQL server with the TimescaleDB extension, e.g.
# postgresql://postgres:secret@127.0.0.1:5432/postgres. The user must be allowed to create databases. The tests, that
# need it, are skipped without it.
POSTGRES_URI_VARIABLE = "KRAKEN_TEST_POSTGRES_URI"
# Set to 1 by CI, so that the tests fail instead of being skipped, if the URI is missing
POSTGRES_REQUIRED_VARIABLE = "KRAKEN_TEST_POSTGRES_REQUIRED"
# The schema of the production database, see the file
SCHEMA_FILE = Path(__file__).parent / "schema.sql"
POSTGRES_TIMEOUT = 10  # in s


def _with_database(uri: str, database: str) -> str:
    """Return the URI with the database replaced."""
    return urlunsplit(urlsplit(uri)._replace(path=f"/{database}"))


async def _check_postgres(uri: str) -> None:
    """Fail the test, unless the server can be reached and has the TimescaleDB extension."""
    try:
        conn = await asyncpg.connect(uri, timeout=POSTGRES_TIMEOUT)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:  # TimeoutError is an OSError
        pytest.fail(f"Cannot connect to the PostgreSQL server at {POSTGRES_URI_VARIABLE}: {exc!r}")
    try:
        if not await conn.fetchval("SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'timescaledb')"):
            pytest.fail(f"The PostgreSQL server at {POSTGRES_URI_VARIABLE} does not have the timescaledb extension")
    finally:
        await conn.close()


@pytest.fixture(name="postgres_uri", scope="session")
def postgres_uri_fixture() -> str:
    """
    The URI of the PostgreSQL server to test against. Skip the test, if none is configured, unless it is required.
    A server, that is configured, must be reachable and have the TimescaleDB extension, otherwise the tests fail.
    """
    uri = os.environ.get(POSTGRES_URI_VARIABLE, "")
    if not uri:
        if os.environ.get(POSTGRES_REQUIRED_VARIABLE) == "1":
            pytest.fail(f"{POSTGRES_REQUIRED_VARIABLE}=1, but {POSTGRES_URI_VARIABLE} is not set")
        pytest.skip(f"Needs PostgreSQL with TimescaleDB: set {POSTGRES_URI_VARIABLE}")
    asyncio.run(_check_postgres(uri))
    return uri


@pytest.fixture(name="postgres_database")
def postgres_database_fixture(postgres_uri: str) -> Iterator[str]:
    """
    An empty database with a unique name of its own and the TimescaleDB extension, that is dropped after the test.
    Returns its URI. The tests run their own event loop, so they connect to it themselves.
    """
    name = f"kraken_test_{uuid4().hex}"
    uri = _with_database(postgres_uri, name)

    async def create() -> None:
        conn = await asyncpg.connect(postgres_uri, timeout=POSTGRES_TIMEOUT)
        try:
            await conn.execute(f'CREATE DATABASE "{name}"')
        finally:
            await conn.close()
        conn = await asyncpg.connect(uri, timeout=POSTGRES_TIMEOUT)
        try:
            await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
        finally:
            await conn.close()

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


@pytest.fixture(name="postgres_schema")
def postgres_schema_fixture(postgres_database: str) -> str:
    """A database like `postgres_database` with the schema of the production database (tests/schema.sql)."""

    async def apply() -> None:
        conn = await asyncpg.connect(postgres_database, timeout=POSTGRES_TIMEOUT)
        try:
            await conn.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
        finally:
            await conn.close()

    asyncio.run(apply())
    return postgres_database


def pytest_collection_modifyitems(items):
    """Mark the tests, that use the real database, so that `-m postgres` or `-m "not postgres"` selects them."""
    for item in items:
        if "postgres_uri" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.postgres)
