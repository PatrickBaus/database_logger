"""
Tests of the migrations, that the logger applies at startup with the migration login, before its workers start. The
settings and the errors are tested without a database, the migrations against a real PostgreSQL, see "Tests" in the
README.
"""

import asyncio
import functools
import logging
from urllib.parse import urlsplit

import asyncpg
import pytest

import database_logger
from database_logger import DatabaseLogger
from schema_migrations import MigrationError, check_schema, current_migration, latest_migration, migrate
from settings_sources import FileSecretsSource
from tests.helpers import ADD_GADGETS, ADD_LABEL, gadget_migrations, run_with_connection, write_migration
from tests.test_daemon import ENVIRONMENT_VARIABLES, Workers
from typedefs import DatabaseParams

NO_LOGIN = (
    "No migration login set (MIGRATION_DATABASE_USER, MIGRATION_DATABASE_PASSWORD). Skipping the migrations of the"
    " sensor data database. The logger only writes to it, if it is at the schema of this version."
)


@pytest.fixture(name="environment")
def fixture_environment(monkeypatch, tmp_path) -> pytest.MonkeyPatch:
    """The settings required to start the logger, without the migration login. There is no .env file."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(FileSecretsSource, "_reported", set())
    for name in ENVIRONMENT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MQTT_HOST", "broker")
    monkeypatch.setenv("DATABASE_HOST", "database")
    monkeypatch.setenv("DATABASE_USER", "user")
    monkeypatch.setenv("DATABASE_PASSWORD", "secret")
    return monkeypatch


def get_log(caplog) -> list[tuple[int, str]]:
    """Get the log level and the message of everything logged by the logger and the migrations."""
    return [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.name in ("database_logger", "schema_migrations")
    ]


def login_of(uri: str) -> DatabaseParams:
    """Return the parameters of the connection to the database `uri` as the migration login."""
    parts = urlsplit(uri)
    return DatabaseParams.model_validate(
        {
            "host": f"{parts.hostname}:{parts.port}",
            "username": parts.username,
            "password": parts.password,
            "database": parts.path.lstrip("/"),
            "command_timeout": 5,
        }
    )


def connecting(login: DatabaseParams) -> tuple[int, str]:
    """The message logged, when the logger connects to migrate the database."""
    return logging.INFO, f"Connecting to the database at '{login.host[0]}:{login.host[1]}' to migrate it."


def migrate_from(monkeypatch, path) -> None:
    """Let the logger apply the migrations in `path` instead of its own."""
    monkeypatch.setattr(database_logger, "migrate", functools.partial(migrate, path=path))


# ----------------------------------------------------------------------------------------------------------------------
# Without a database
# ----------------------------------------------------------------------------------------------------------------------


def test_without_migration_login(caplog):
    """Without the migration login, the migrations are skipped. The logger starts anyway."""
    assert asyncio.run(DatabaseLogger().migrate_database(None))

    assert get_log(caplog) == [(logging.WARNING, NO_LOGIN)]


@pytest.mark.parametrize(["name", "missing"], [["USER", "PASSWORD"], ["PASSWORD", "USER"]])
def test_half_a_migration_login(name, missing, environment, caplog):
    """A migration login, that is only half set, is a mistake. The logger does not start and names the missing part."""
    environment.setenv(f"MIGRATION_DATABASE_{name}", "hidden-value")
    workers = Workers(environment)

    assert asyncio.run(DatabaseLogger().run()) == 1

    assert not workers.migration_logins and not workers.consumers
    assert get_log(caplog)[-1] == (
        logging.CRITICAL,
        f"Cannot start the Kraken logger. Invalid settings:\n  MIGRATION_DATABASE_*: MIGRATION_DATABASE_{missing} is"
        f" not set, but MIGRATION_DATABASE_{name} is. Set MIGRATION_DATABASE_{missing} (or"
        f" MIGRATION_DATABASE_{missing}_FILE) to apply the migrations at startup, or remove MIGRATION_DATABASE_{name}"
        " to skip them.",
    )
    assert "hidden-value" not in caplog.text


def test_invalid_migrations(environment, caplog):
    """Migrations, that cannot be loaded, stop the logger, with or without the migration login."""

    def fail(*_args):
        raise MigrationError("The migration 2026-01-01T000000Z_example does not define forward().")

    environment.setattr(database_logger, "load_migrations", fail)
    workers = Workers(environment)

    assert asyncio.run(DatabaseLogger().run()) == 1

    assert not workers.migration_logins and not workers.consumers
    assert get_log(caplog)[-1] == (
        logging.CRITICAL,
        "Cannot start the Kraken logger. The migration 2026-01-01T000000Z_example does not define forward().",
    )


def test_failed_migration_stops_the_logger(environment):
    """The workers are not started, if the migrations fail."""
    workers = Workers(environment)

    async def fail(_self, _login):
        return False

    environment.setattr(DatabaseLogger, "migrate_database", fail)

    assert asyncio.run(DatabaseLogger().run()) == 1

    assert not workers.consumers and not workers.producers


# ----------------------------------------------------------------------------------------------------------------------
# Migrating a real database
# ----------------------------------------------------------------------------------------------------------------------


def test_the_logger_migrates_the_database(environment, postgres_database, tmp_path, caplog):
    """The logger applies its migrations with the migration login, then starts the workers."""
    migrate_from(environment, gadget_migrations(tmp_path))
    parts = urlsplit(postgres_database)
    environment.setenv("DATABASE_HOST", f"{parts.hostname}:{parts.port}")
    environment.setenv("DATABASE_NAME", parts.path.lstrip("/"))
    environment.setenv("MIGRATION_DATABASE_USER", str(parts.username))
    environment.setenv("MIGRATION_DATABASE_PASSWORD", str(parts.password))
    migrate_database = DatabaseLogger.migrate_database
    workers = Workers(environment)
    environment.setattr(DatabaseLogger, "migrate_database", migrate_database)  # Only the workers are replaced

    with caplog.at_level(logging.INFO):
        assert asyncio.run(DatabaseLogger().run(number_of_publishers=1)) == 0

    assert len(workers.consumers) == 1
    assert run_with_connection(postgres_database, current_migration) == ADD_LABEL
    assert f"Migrated the sensor data database to {ADD_LABEL}." in caplog.messages


def test_migrate_database(monkeypatch, postgres_database, tmp_path, caplog):
    """The database is migrated to the schema of this version, and the connection is closed afterwards."""
    path = gadget_migrations(tmp_path)
    migrate_from(monkeypatch, path)
    login = login_of(postgres_database)

    with caplog.at_level(logging.INFO):
        assert asyncio.run(DatabaseLogger().migrate_database(login))

    run_with_connection(postgres_database, lambda conn: check_schema(conn, path))
    assert get_log(caplog) == [
        connecting(login),
        (logging.INFO, f"Migrating the sensor data database forward: {ADD_GADGETS}."),
        (logging.INFO, f"Migrating the sensor data database forward: {ADD_LABEL}."),
        (logging.INFO, f"Migrated the sensor data database to {ADD_LABEL}."),
    ]
    connections = run_with_connection(
        postgres_database,
        lambda conn: conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
            " AND backend_type = 'client backend'"  # Not the background workers of TimescaleDB
        ),
    )
    assert connections == 0


def test_a_failed_migration(monkeypatch, postgres_database, tmp_path, caplog):
    """A migration, that fails, is logged without a traceback, and the logger stops."""
    write_migration(tmp_path, ADD_GADGETS, "async def forward(connection):\n    await connection.execute('SELECT x')\n")
    migrate_from(monkeypatch, tmp_path)

    assert not asyncio.run(DatabaseLogger().migrate_database(login_of(postgres_database)))

    assert get_log(caplog) == [
        (
            logging.CRITICAL,
            f'Cannot start the Kraken logger. Cannot migrate forward {ADD_GADGETS}: UndefinedColumnError: column "x"'
            " does not exist",
        )
    ]
    assert not any(record.exc_info for record in caplog.records)


def test_a_disabled_migration_does_not_stop_the_logger(monkeypatch, postgres_database, tmp_path, caplog):
    """The dry run of a disabled migration, that would fail, is only logged. The logger keeps the old schema."""
    path = gadget_migrations(tmp_path)
    write_migration(
        path,
        "2026-01-03T000000Z_broken",
        "ENABLED = False\n\nasync def forward(connection):\n    await connection.execute('SELECT x')\n",
    )
    migrate_from(monkeypatch, path)

    assert asyncio.run(DatabaseLogger().migrate_database(login_of(postgres_database)))

    assert get_log(caplog) == [
        (
            logging.WARNING,
            "The migration 2026-01-03T000000Z_broken is pending, but not enabled in this version of the logger yet."
            " Running a dry run of it.",
        ),
        (
            logging.ERROR,
            'Dry run: Migrating forward 2026-01-03T000000Z_broken would fail: UndefinedColumnError: column "x" does'
            " not exist. Nothing was changed. Fix the issue before the migration is enabled.",
        ),
    ]
    run_with_connection(postgres_database, lambda conn: check_schema(conn, path))


def test_a_rejected_login_is_retried(monkeypatch, postgres_database, sleep_delays, caplog):
    """
    A login, that the database rejects, needs a change of the database or of the settings. Like Kraken, the logger logs
    it once and tries again every 5 s, until the login works.
    """
    login = login_of(postgres_database)
    host = f"{login.host[0]}:{login.host[1]}"
    real_connect = asyncpg.connect
    attempts = []

    async def connect(**kwargs):
        attempts.append(kwargs)
        if len(attempts) <= 3:
            # The real error of a wrong password, as asyncpg raises it
            return await real_connect(**(kwargs | {"password": "wrong-password"}))
        return await real_connect(**kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)

    with caplog.at_level(logging.INFO):
        assert asyncio.run(DatabaseLogger().migrate_database(login))
    monkeypatch.undo()  # The tests connect with asyncpg as well

    assert len(attempts) == 4
    assert get_log(caplog)[:2] == [
        connecting(login),
        (
            logging.ERROR,
            f"The database ({host}) rejected the login: password authentication failed for user"
            f' "{login.username}". Check MIGRATION_DATABASE_USER and MIGRATION_DATABASE_PASSWORD. Retrying every 5 s.',
        ),
    ]
    assert not any("rejected the login" in message for _, message in get_log(caplog)[2:])
    assert sleep_delays[0] == 0 and sleep_delays[1:] == [pytest.approx(5, abs=0.5)] * 3
    assert run_with_connection(postgres_database, current_migration) == latest_migration()


def test_a_missing_database_stops_the_logger(postgres_database, caplog):
    """An error of the database, that is not about the login, e.g. a database, that does not exist, stops the logger."""
    login = login_of(postgres_database).model_copy(update={"database": "kraken_test_missing_database"})

    assert not asyncio.run(DatabaseLogger().migrate_database(login))

    assert get_log(caplog) == [
        (
            logging.CRITICAL,
            f"Cannot start the Kraken logger. Database ({login.host[0]}:{login.host[1]}) error: database"
            ' "kraken_test_missing_database" does not exist.',
        )
    ]


@pytest.mark.parametrize(
    "case",
    [
        [ConnectionRefusedError(111, "Connect call failed"), "Connection refused by database host ({host})."],
        [TimeoutError(), "Connection to database host ({host}) timed out."],
        [
            asyncpg.exceptions.CannotConnectNowError("the database system is starting up"),
            "Database ({host}) error: the database system is starting up.",
        ],
        [
            asyncpg.exceptions.TooManyConnectionsError("sorry, too many clients already"),
            "Database ({host}) error: sorry, too many clients already.",
        ],
    ],
)
def test_connection_errors_are_retried(case, monkeypatch, postgres_database, sleep_delays, caplog):
    """The database cannot be reached for now: connecting is retried after the reconnect interval."""
    error, message = case
    login = login_of(postgres_database)
    host = f"{login.host[0]}:{login.host[1]}"
    real_connect = asyncpg.connect
    attempts = []

    async def connect(**kwargs):
        attempts.append(kwargs)
        if len(attempts) == 1:
            raise error
        return await real_connect(**kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)

    with caplog.at_level(logging.INFO):
        assert asyncio.run(DatabaseLogger().migrate_database(login))
    monkeypatch.undo()  # The tests connect with asyncpg as well

    assert get_log(caplog)[:4] == [
        connecting(login),
        (logging.ERROR, f"{message.format(host=host)} Retrying."),
        (logging.INFO, "Delaying reconnect by 3 s."),
        connecting(login),
    ]
    assert sleep_delays[0] == 0 and sleep_delays[1] == pytest.approx(3, abs=0.5)
    assert run_with_connection(postgres_database, current_migration) == latest_migration()


def test_a_lost_connection_is_retried(monkeypatch, postgres_database, tmp_path, sleep_delays, caplog):
    """A migration, whose connection is lost, is rolled back by the database and applied again."""
    flag = tmp_path / "lose_the_connection"
    flag.touch()
    path = tmp_path / "migrations"
    path.mkdir()
    write_migration(
        path,
        ADD_GADGETS,
        f"""
        from pathlib import Path

        async def forward(connection):
            await connection.execute("CREATE TABLE gadgets (id integer)")
            if Path({str(flag)!r}).exists():
                Path({str(flag)!r}).unlink()
                await connection.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        """,
    )
    migrate_from(monkeypatch, path)
    login = login_of(postgres_database)

    with caplog.at_level(logging.INFO):
        assert asyncio.run(DatabaseLogger().migrate_database(login))

    assert (
        logging.ERROR,
        f"Database ({login.host[0]}:{login.host[1]}) error: connection was closed in the middle of operation:"
        " terminating connection due to administrator command. Retrying.",
    ) in get_log(caplog)
    assert len(sleep_delays) == 2
    assert run_with_connection(postgres_database, current_migration) == ADD_GADGETS
