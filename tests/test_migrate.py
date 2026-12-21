"""
Tests of migrate.py, the command, that shows and changes the schema version of the sensor data database. The settings
and the errors are tested without a database, the commands against a real PostgreSQL, see "Tests" in the README.
"""

import logging
import runpy
import socket
import sys
from collections.abc import Awaitable
from urllib.parse import urlsplit

import asyncpg
import pytest

import migrate
from schema_migrations import current_migration as migrate_current
from settings_sources import FileSecretsSource
from tests.helpers import (
    ADD_GADGETS,
    ADD_LABEL,
    gadget_migrations,
    run_sql,
    run_with_connection,
    temporary_database,
    write_migration,
)

VARIABLES = [
    "DATABASE_HOST",
    "DATABASE_NAME",
    "DATABASE_COMMAND_TIMEOUT",
    "DATABASE_USER",
    "DATABASE_PASSWORD",
    "MIGRATION_DATABASE_USER",
    "MIGRATION_DATABASE_PASSWORD",
]


@pytest.fixture(name="environment")
def fixture_environment(monkeypatch, tmp_path) -> pytest.MonkeyPatch:
    """No .env file and no database settings in the environment. The reported secret files are forgotten."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(FileSecretsSource, "_reported", set())
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(f"{name}_FILE", raising=False)
    return monkeypatch


@pytest.fixture(name="database_environment")
def fixture_database_environment(environment, postgres_database, tmp_path) -> pytest.MonkeyPatch:
    """
    The settings of migrate.py for the database `postgres_database`. The password of the migration login is read from
    a secret file. migrate.py applies the gadget migrations written for the test, not those of the logger.
    """
    migrations = tmp_path / "migrations"
    migrations.mkdir()
    environment.setattr(migrate, "MIGRATIONS_PATH", gadget_migrations(migrations))
    uri = urlsplit(postgres_database)
    password_file = tmp_path / "migration_password"
    password_file.write_text(f"{uri.password}\n", encoding="utf-8")
    environment.setenv("DATABASE_HOST", f"{uri.hostname}:{uri.port}")
    environment.setenv("DATABASE_NAME", uri.path.lstrip("/"))
    environment.setenv("MIGRATION_DATABASE_USER", str(uri.username))
    environment.setenv("MIGRATION_DATABASE_PASSWORD_FILE", str(password_file))
    return environment


def free_port() -> int:
    """Return a port of the loopback interface, that nobody listens on."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def errors(caplog) -> list[str]:
    """Return the errors logged."""
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]


def test_a_command_is_required(capsys):
    """migrate.py needs a command."""
    with pytest.raises(SystemExit) as exit_status:
        migrate.parse_arguments([])

    assert exit_status.value.code == 2
    assert "the following arguments are required: command" in capsys.readouterr().err


def test_back_needs_a_target():
    """`back` needs the migration to go back to."""
    with pytest.raises(SystemExit):
        migrate.parse_arguments(["back"])

    assert migrate.parse_arguments(["back", "initial"]).target == "initial"


def test_missing_settings(environment, caplog):
    """
    The missing settings are reported at once, without a traceback. The login of the logger is not used by migrate.py.
    """
    environment.setenv("DATABASE_USER", "logger-user")
    environment.setenv("DATABASE_PASSWORD", "logger-password")
    environment.setenv("MIGRATION_DATABASE_PASSWORD", "hidden-pw")

    assert migrate.main(["status"]) == 1

    assert errors(caplog) == ["Invalid settings:\n  DATABASE_HOST: not set\n  MIGRATION_DATABASE_USER: not set"]
    assert "Traceback" not in caplog.text and "hidden-pw" not in caplog.text


def test_connection_refused(environment, caplog):
    """An error of the connection is reported without a traceback."""
    port = free_port()
    environment.setenv("DATABASE_HOST", f"127.0.0.1:{port}")
    environment.setenv("MIGRATION_DATABASE_USER", "owner")
    environment.setenv("MIGRATION_DATABASE_PASSWORD", "hidden-pw")

    assert migrate.main(["forward"]) == 1

    assert errors(caplog) == [f"Connection refused by database host (127.0.0.1:{port})."]


@pytest.mark.parametrize(
    ["error", "message"],
    [
        [
            asyncpg.exceptions.InvalidPasswordError('password authentication failed for user "owner"'),
            'The database (database:5433) rejected the login: password authentication failed for user "owner". Check'
            " MIGRATION_DATABASE_USER and MIGRATION_DATABASE_PASSWORD.",
        ],
        [
            asyncpg.exceptions.InsufficientPrivilegeError("permission denied for schema public"),
            "Database (database:5433) error: permission denied for schema public.",
        ],
        [
            asyncpg.exceptions.ConnectionDoesNotExistError("connection was closed in the middle of operation"),
            "Database (database:5433) error: connection was closed in the middle of operation.",
        ],
        [
            asyncpg.exceptions.InterfaceError("cannot perform operation: another operation is in progress"),
            "Database (database:5433) error: cannot perform operation: another operation is in progress.",
        ],
        [ConnectionRefusedError(111, "Connect call failed"), "Connection refused by database host (database:5433)."],
        [TimeoutError(), "Connection to database host (database:5433) timed out."],
        [
            OSError(-2, "Name or service not known"),
            "Socket error on the connection to the database (database:5433): [Errno -2] Name or service not known.",
        ],
    ],
)
def test_database_errors(error, message, environment, caplog):
    """The errors of the database are reported in a single line, without a traceback, like the logger does."""

    async def fail(**_kwargs):
        raise error

    environment.setattr(asyncpg, "connect", fail)
    environment.setenv("DATABASE_HOST", "database:5433")
    environment.setenv("MIGRATION_DATABASE_USER", "owner")
    environment.setenv("MIGRATION_DATABASE_PASSWORD", "hidden-pw")

    assert migrate.main(["status"]) == 1

    assert errors(caplog) == [message]


class FakeConnection:
    """A connection to a migrated database, that does not answer, when it is closed."""

    def __init__(self) -> None:
        self.closed = False

    async def fetchrow(self, query: str) -> dict[str, str]:
        """Return the current migration."""
        assert query == "SELECT name FROM schema_migrations WHERE is_current"
        return {"name": ADD_GADGETS}

    async def close(self, timeout: float) -> None:
        """Give up closing the connection like asyncpg."""
        assert timeout == migrate.CLOSE_TIMEOUT
        self.closed = True
        raise TimeoutError


def test_connection_not_closed_in_time(environment, capsys):
    """A connection, that cannot be closed in time, is dropped by asyncpg. The command still succeeds."""
    conn = FakeConnection()
    attempts = []

    async def connect(**kwargs):
        attempts.append(kwargs)
        return conn

    environment.setattr(asyncpg, "connect", connect)
    environment.setenv("DATABASE_HOST", "database")
    environment.setenv("DATABASE_COMMAND_TIMEOUT", "7")
    environment.setenv("DATABASE_USER", "logger-user")
    environment.setenv("MIGRATION_DATABASE_USER", "owner")
    environment.setenv("MIGRATION_DATABASE_PASSWORD", "hidden-pw")

    assert migrate.main(["status"]) == 0

    assert conn.closed
    # The command timeout only limits connecting: migrating may take longer
    assert attempts == [
        {
            "host": "database",
            "port": 5432,
            "user": "owner",
            "password": "hidden-pw",
            "database": "sensors",
            "timeout": 7,
        }
    ]
    assert f"The sensor data database is at: {ADD_GADGETS}" in capsys.readouterr().out


def test_main_module(environment, caplog):
    """migrate.py exits with the status of the command."""
    environment.setattr(sys, "argv", ["migrate.py", "status"])

    with pytest.raises(SystemExit) as exit_status:
        runpy.run_path(migrate.__file__, run_name="__main__")

    assert exit_status.value.code == 1
    assert errors(caplog)[0].startswith("Invalid settings:")


@pytest.mark.usefixtures("database_environment")
def test_commands(postgres_database, capsys, caplog):
    """`status`, `forward` and `back` against a real database."""
    assert migrate.main(["status"]) == 0
    assert capsys.readouterr().out == (
        f"The sensor data database is at: initial\nThis version of the logger uses: {ADD_LABEL}\n"
    )

    with caplog.at_level(logging.INFO):
        assert migrate.main(["forward"]) == 0
    assert f"Migrated the sensor data database to {ADD_LABEL}." in caplog.text
    assert run_with_connection(postgres_database, lambda conn: conn.fetchval("SELECT count(label) FROM gadgets")) == 0

    assert migrate.main(["status"]) == 0
    assert capsys.readouterr().out == (
        f"The sensor data database is at: {ADD_LABEL}\nThis version of the logger uses: {ADD_LABEL}\n"
    )

    assert migrate.main(["back", ADD_GADGETS]) == 0
    assert migrate.main(["back", "initial"]) == 0
    assert migrate.main(["status"]) == 0
    assert capsys.readouterr().out.startswith("The sensor data database is at: initial\n")


@pytest.mark.usefixtures("database_environment")
def test_migration_errors(caplog):
    """An error of the migrations is reported without a traceback."""
    assert migrate.main(["back", "2026-01-01T000000Z_unknown"]) == 1

    assert errors(caplog) == ["The migration 2026-01-01T000000Z_unknown is unknown to this version of the logger."]


@pytest.mark.usefixtures("database_environment")
def test_wrong_password(tmp_path, caplog):
    """A login, that the database rejects, is reported with the names of the settings to check."""
    (tmp_path / "migration_password").write_text("wrong-password", encoding="utf-8")

    assert migrate.main(["status"]) == 1

    assert len(errors(caplog)) == 1
    assert errors(caplog)[0].endswith("Check MIGRATION_DATABASE_USER and MIGRATION_DATABASE_PASSWORD.")


@pytest.mark.usefixtures("database_environment")
def test_forward_twice(caplog):
    """Migrating a database, that is up to date, does nothing."""
    assert migrate.main(["forward"]) == 0

    with caplog.at_level(logging.INFO):
        assert migrate.main(["forward"]) == 0

    assert "The sensor data database is up to date." in caplog.text


def test_dry_run_option():
    """`forward` and `back` take --dry-run."""
    assert migrate.parse_arguments(["forward", "--dry-run"]).dry_run
    assert not migrate.parse_arguments(["forward"]).dry_run
    assert migrate.parse_arguments(["back", "initial", "--dry-run"]).dry_run


@pytest.mark.usefixtures("database_environment")
def test_a_dry_run_changes_nothing(postgres_database, caplog):
    """`forward --dry-run` and `back --dry-run` only check the migrations and log the issues."""
    with caplog.at_level(logging.INFO):
        assert migrate.main(["forward", "--dry-run"]) == 0
    assert run_with_connection(postgres_database, migrate_current) is None
    assert caplog.messages[-1] == "Dry run: The migrations would succeed. Nothing was changed."

    assert migrate.main(["forward"]) == 0
    caplog.clear()
    with caplog.at_level(logging.INFO):
        assert migrate.main(["back", "initial", "--dry-run"]) == 0
    assert run_with_connection(postgres_database, migrate_current) == ADD_LABEL
    assert caplog.messages[-1] == "Dry run: The migrations would succeed. Nothing was changed."


@pytest.mark.usefixtures("database_environment")
def test_a_dry_run_that_finds_an_issue(monkeypatch, tmp_path, caplog):
    """A dry run, that finds an issue, is reported without a traceback and fails with exit code 1."""
    write_migration(
        tmp_path, "2026-01-01T000000Z_broken", "async def forward(connection):\n    raise ValueError('x')\n"
    )
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", tmp_path)

    assert migrate.main(["forward", "--dry-run"]) == 1

    assert errors(caplog) == [
        "Dry run: Migrating forward 2026-01-01T000000Z_broken would fail: ValueError: x. Nothing was changed."
    ]
    assert not any(record.exc_info for record in caplog.records)


@pytest.mark.usefixtures("database_environment")
def test_disabled_migrations(monkeypatch, tmp_path, capsys, caplog):
    """
    `status` lists the pending migrations, that are not enabled yet. `forward` applies the enabled ones and succeeds,
    even if the dry run of the disabled ones finds an issue, which it logs.
    """
    write_migration(tmp_path, "2026-01-01T000000Z_first")
    write_migration(tmp_path, "2026-01-02T000000Z_second", "ENABLED = False")
    write_migration(
        tmp_path,
        "2026-01-03T000000Z_third",
        "ENABLED = False\n\nasync def forward(connection):\n    raise ValueError('x')\n",
    )
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", tmp_path)

    assert migrate.main(["status"]) == 0
    assert capsys.readouterr().out == (
        "The sensor data database is at: initial\n"
        "This version of the logger uses: 2026-01-01T000000Z_first\n"
        "Pending, but not enabled yet: 2026-01-02T000000Z_second\n"
        "Pending, but not enabled yet: 2026-01-03T000000Z_third\n"
    )

    assert migrate.main(["forward"]) == 0
    assert errors(caplog) == [
        "Dry run: Migrating forward 2026-01-03T000000Z_third would fail: ValueError: x. Nothing was changed. Fix the"
        " issue before the migration is enabled."
    ]

    assert migrate.main(["status"]) == 0
    assert capsys.readouterr().out.splitlines()[2:] == [
        "Pending, but not enabled yet: 2026-01-02T000000Z_second",
        "Pending, but not enabled yet: 2026-01-03T000000Z_third",
    ]


@pytest.mark.usefixtures("database_environment")
def test_status_of_a_database_at_a_disabled_migration(monkeypatch, tmp_path, capsys):
    """A disabled migration, that a newer version applied, is not pending."""
    write_migration(tmp_path, "2026-01-01T000000Z_first")
    write_migration(tmp_path, "2026-01-02T000000Z_second")
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", tmp_path)
    assert migrate.main(["forward"]) == 0
    write_migration(tmp_path, "2026-01-02T000000Z_second", "ENABLED = False")
    write_migration(tmp_path, "2026-01-03T000000Z_third", "ENABLED = False")

    assert migrate.main(["status"]) == 0

    assert capsys.readouterr().out == (
        "The sensor data database is at: 2026-01-02T000000Z_second\n"
        "This version of the logger uses: 2026-01-01T000000Z_first\n"
        "Pending, but not enabled yet: 2026-01-03T000000Z_third\n"
    )


# Two rollups like those of the logger, on a hypertable of their own. They hold only the refreshed data, so that the
# tests see, what `backfill` filled. The hourly one is computed from the 5-minute one, and its name sorts first, so that
# refreshing in the order of the names would fill it before its source.
READINGS = """
    CREATE TABLE readings ("time" timestamptz NOT NULL, value double precision NOT NULL);
    SELECT create_hypertable('readings', 'time', chunk_time_interval => INTERVAL '7 days');
    CREATE MATERIALIZED VIEW readings_b_5m WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
        SELECT time_bucket(INTERVAL '5 minutes', "time") AS bucket, count(*) AS count FROM readings GROUP BY bucket
    WITH NO DATA;
    CREATE MATERIALIZED VIEW readings_a_1h WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
        SELECT time_bucket(INTERVAL '1 hour', bucket) AS bucket, sum(count)::bigint AS count FROM readings_b_5m
        GROUP BY time_bucket(INTERVAL '1 hour', bucket)
    WITH NO DATA;
"""
# One value per minute over the last 20 days
INSERT_READINGS = """
    INSERT INTO readings SELECT t, 1 FROM generate_series(now() - INTERVAL '20 days', now(), INTERVAL '1 minute') AS t
"""


def filled(conn: asyncpg.Connection) -> Awaitable[asyncpg.Record]:
    """Return the number of rows in `readings` and the number of values in each rollup."""
    return conn.fetchrow(
        "SELECT (SELECT count(*) FROM readings) AS raw, (SELECT sum(count) FROM readings_b_5m) AS five_minutes,"
        " (SELECT sum(count) FROM readings_a_1h) AS hourly"
    )


@pytest.mark.usefixtures("database_environment")
def test_backfill(postgres_database, caplog):
    """`backfill` fills the rollups with all the data, one week at a time, the rollup of another rollup last."""
    run_sql(postgres_database, READINGS + INSERT_READINGS)
    assert tuple(run_with_connection(postgres_database, filled)) == (28801, None, None)

    with caplog.at_level(logging.INFO, logger="migrate"):
        assert migrate.main(["backfill"]) == 0

    raw, five_minutes, hourly = run_with_connection(postgres_database, filled)
    assert raw == five_minutes == hourly
    messages = [record.getMessage() for record in caplog.records if record.name == "migrate"]
    five_minute_messages = [message for message in messages if "readings_b_5m" in message]
    # The 5-minute rollup first. Its source starts with the chunk, that holds the time 20 days ago: 3 or 4 weeks.
    assert messages[: len(five_minute_messages)] == five_minute_messages
    windows = len(five_minute_messages)
    assert windows in (3, 4)
    assert five_minute_messages[0].startswith("Filled public.readings_b_5m up to ")
    assert five_minute_messages[0].endswith(f" UTC (1 of {windows}).")
    assert five_minute_messages[-1] == f"Filled public.readings_b_5m up to the latest data ({windows} of {windows})."
    # The hourly rollup is computed from the 5-minute one, whose chunks are longer, so it may need more windows
    hourly_messages = messages[windows:]
    assert all(message.startswith("Filled public.readings_a_1h up to ") for message in hourly_messages)
    assert hourly_messages[-1] == (
        f"Filled public.readings_a_1h up to the latest data ({len(hourly_messages)} of {len(hourly_messages)})."
    )

    # It is safe to run again
    assert migrate.main(["backfill"]) == 0
    assert tuple(run_with_connection(postgres_database, filled)) == (raw, five_minutes, hourly)


def test_backfill_without_data(postgres_database, caplog):
    """A rollup, whose source has no data yet, is skipped."""
    run_sql(postgres_database, READINGS)

    with caplog.at_level(logging.INFO, logger="migrate"):
        run_with_connection(postgres_database, migrate.backfill)

    assert [record.getMessage() for record in caplog.records if record.name == "migrate"] == [
        "There is no data to fill public.readings_b_5m with.",
        "There is no data to fill public.readings_a_1h with.",
    ]


def test_backfill_without_rollups(postgres_database, caplog):
    """A database without rollups, e.g. before the migration, that adds them, is left as it is."""
    with caplog.at_level(logging.INFO, logger="migrate"):
        run_with_connection(postgres_database, migrate.backfill)

    assert caplog.messages == ["There are no rollups to fill. They are added by a migration."]


def test_backfill_without_timescaledb(postgres_uri, caplog):
    """A plain PostgreSQL has no rollups."""
    with temporary_database(postgres_uri, timescaledb=False) as uri:
        with caplog.at_level(logging.INFO, logger="migrate"):
            run_with_connection(uri, migrate.backfill)

    assert caplog.messages == ["The timescaledb extension is not installed, so there are no rollups to fill."]
