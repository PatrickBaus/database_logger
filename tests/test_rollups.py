"""
Tests of the filling of the rollups, by the logger at startup and by `migrate.py backfill`, against a real PostgreSQL
with TimescaleDB, see "Tests" in the README. The rollups of the tests are their own, not those of the migrations.
"""

import asyncio
import logging
import re
from collections.abc import Awaitable

import asyncpg

import database_logger
from database_logger import DatabaseLogger
from rollups import backfill
from tests.helpers import run_sql, run_with_connection, temporary_database
from tests.test_daemon import Workers
from tests.test_startup_migration import fixture_environment, login_of  # pylint: disable=unused-import

# Two rollups like those of the logger, on a hypertable of their own. They hold only the refreshed data, so that the
# tests see, what was filled. The hourly one is computed from the 5-minute one, and its name sorts first, so that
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
SUMMARY = re.compile(r"Filled the rollups in \d+:\d\d:\d\d: (\d+) of (\d+) weeks needed a refresh\.")


def filled(conn: asyncpg.Connection) -> Awaitable[asyncpg.Record]:
    """Return the number of rows in `readings` and the number of values in each rollup."""
    return conn.fetchrow(
        "SELECT (SELECT count(*) FROM readings) AS raw, (SELECT sum(count) FROM readings_b_5m) AS five_minutes,"
        " (SELECT sum(count) FROM readings_a_1h) AS hourly"
    )


def messages(caplog) -> list[str]:
    """Return the messages of the module rollups."""
    return [record.getMessage() for record in caplog.records if record.name == "rollups"]


def summary(caplog) -> tuple[int, int]:
    """Return the number of weeks refreshed and of all weeks from the summary, which is the last message."""
    match = SUMMARY.fullmatch(messages(caplog)[-1])
    assert match, messages(caplog)[-1]
    return int(match[1]), int(match[2])


def test_the_rollups_are_filled_one_week_at_a_time(postgres_database, caplog):
    """All the data is filled into the rollups, a week at a time, and the rollup of another rollup after it."""
    run_sql(postgres_database, READINGS + INSERT_READINGS)
    assert tuple(run_with_connection(postgres_database, filled)) == (28801, None, None)

    with caplog.at_level(logging.INFO, logger="rollups"):
        run_with_connection(postgres_database, backfill)

    raw, five_minutes, hourly = run_with_connection(postgres_database, filled)
    assert raw == five_minutes == hourly
    progress = messages(caplog)[1:-1]  # Between the start and the summary
    five_minute_progress = [message for message in progress if "readings_b_5m" in message]
    # The 5-minute rollup first. Its source starts with the chunk, that holds the time 20 days ago: 3 or 4 weeks.
    assert progress[: len(five_minute_progress)] == five_minute_progress
    windows = len(five_minute_progress)
    assert windows in (3, 4)
    assert five_minute_progress[0].startswith("Filled public.readings_b_5m up to ")
    assert five_minute_progress[0].endswith(f" UTC (1 of {windows}).")
    assert five_minute_progress[-1] == f"Filled public.readings_b_5m up to the latest data ({windows} of {windows})."
    # The hourly rollup is computed from the 5-minute one, whose chunks are longer, so it may span more weeks
    hourly_progress = progress[windows:]
    assert all(
        message.startswith(("Filled public.readings_a_1h", "Checked public.readings_a_1h"))
        for message in progress[windows:]
    )
    assert summary(caplog)[1] == len(progress) == windows + len(hourly_progress)


def test_the_weeks_up_to_date_are_only_checked(postgres_database, caplog):
    """A second run refreshes nothing. Late data in an old week is filled in by the next run."""
    run_sql(postgres_database, READINGS + INSERT_READINGS)
    run_with_connection(postgres_database, backfill)

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="rollups"):
        run_with_connection(postgres_database, backfill)
    refreshed, total = summary(caplog)
    assert refreshed == 0 and total > 0
    assert all(message.startswith("Checked ") for message in messages(caplog)[1:-1])

    run_sql(postgres_database, "INSERT INTO readings VALUES (now() - INTERVAL '15 days' + INTERVAL '7 seconds', 1)")
    caplog.clear()
    with caplog.at_level(logging.INFO, logger="rollups"):
        run_with_connection(postgres_database, backfill)
    raw, five_minutes, hourly = run_with_connection(postgres_database, filled)
    assert raw == five_minutes == hourly == 28802
    assert summary(caplog) == (2, total)  # The week of the late value, in each rollup


def test_the_progress_can_be_logged_as_debug(postgres_database, caplog):
    """The logger logs the progress as DEBUG, so that a normal start only adds the summary."""
    run_sql(postgres_database, READINGS + INSERT_READINGS)

    with caplog.at_level(logging.INFO, logger="rollups"):
        run_with_connection(postgres_database, lambda conn: backfill(conn, progress_level=logging.DEBUG))

    assert len(messages(caplog)) == 2  # The start and the summary
    summary(caplog)


def test_backfill_without_data(postgres_database, caplog):
    """A rollup, whose source has no data yet, is skipped."""
    run_sql(postgres_database, READINGS)

    with caplog.at_level(logging.INFO, logger="rollups"):
        run_with_connection(postgres_database, backfill)

    assert messages(caplog)[1:3] == [
        "There is no data to fill public.readings_b_5m with.",
        "There is no data to fill public.readings_a_1h with.",
    ]
    assert summary(caplog) == (0, 0)


def test_backfill_without_rollups(postgres_database, caplog):
    """A database without rollups, e.g. before the migration, that adds them, is left as it is."""
    with caplog.at_level(logging.INFO, logger="rollups"):
        run_with_connection(postgres_database, backfill)

    assert messages(caplog) == ["There are no rollups to fill. They are added by a migration."]


def test_backfill_without_timescaledb(postgres_uri, caplog):
    """A plain PostgreSQL has no rollups."""
    with temporary_database(postgres_uri, timescaledb=False) as uri:
        with caplog.at_level(logging.INFO, logger="rollups"):
            run_with_connection(uri, backfill)

    assert messages(caplog) == ["The timescaledb extension is not installed, so there are no rollups to fill."]


# ----------------------------------------------------------------------------------------------------------------------
# The logger fills the rollups at startup
# ----------------------------------------------------------------------------------------------------------------------


def test_the_logger_fills_the_rollups_in_the_background(postgres_database, caplog):
    """The logger fills the rollups with the migration login. Only the summary is logged."""
    run_sql(postgres_database, READINGS + INSERT_READINGS)

    with caplog.at_level(logging.INFO):
        asyncio.run(DatabaseLogger().fill_rollups(login_of(postgres_database)))

    raw, _, hourly = run_with_connection(postgres_database, filled)
    assert raw == hourly
    assert len(messages(caplog)) == 2  # The start and the summary
    summary(caplog)


def test_a_failure_does_not_stop_the_logger(postgres_database, caplog):
    """The error is logged, and the logger keeps running. The next start tries again."""
    login = login_of(postgres_database)
    login = login.model_copy(update={"database": "kraken_test_missing_database"})

    with caplog.at_level(logging.INFO):
        asyncio.run(DatabaseLogger().fill_rollups(login))

    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR] == [
        f"Cannot fill the rollups. Database ({login.host[0]}:{login.host[1]}) error: database"
        ' "kraken_test_missing_database" does not exist. The next start tries again.'
    ]


def test_an_unexpected_error_does_not_stop_the_logger(monkeypatch, postgres_database, caplog):
    """An error, that is not one of the database, is logged with its type."""

    async def fail(_connection, progress_level):
        raise ValueError(f"unexpected at level {progress_level}")

    monkeypatch.setattr(database_logger, "backfill", fail)

    asyncio.run(DatabaseLogger().fill_rollups(login_of(postgres_database)))

    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR] == [
        "Cannot fill the rollups. ValueError('unexpected at level 10') The next start tries again."
    ]


def test_the_rollups_are_filled_with_the_migration_login(environment):
    """The logger starts filling the rollups next to the workers, if the migration login is set."""
    environment.setenv("MIGRATION_DATABASE_USER", "owner")
    environment.setenv("MIGRATION_DATABASE_PASSWORD", "owner-secret")
    workers = Workers(environment)

    assert asyncio.run(DatabaseLogger().run(number_of_publishers=1)) == 0

    assert [(login.username, login.password) for login in workers.rollup_logins] == [("owner", "owner-secret")]
    assert workers.rollup_logins == workers.migration_logins


def test_the_rollups_are_not_filled_without_the_migration_login(environment):
    """Without the migration login, the logger does not own the rollups and leaves them to TimescaleDB."""
    workers = Workers(environment)

    assert asyncio.run(DatabaseLogger().run(number_of_publishers=1)) == 0

    assert not workers.rollup_logins
