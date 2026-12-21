#!/usr/bin/env python3
"""
Show or change the schema version of the sensor data database. The logger never changes the schema. It refuses to write
to a database, that is not at the schema of its version. Apply the migrations with this script, before starting a new
version of the logger:

    python3 migrate.py status
    python3 migrate.py forward --dry-run  # Check the new migrations and log the issues, without changing anything
    python3 migrate.py forward            # Apply the new migrations
    python3 migrate.py back <migration>   # Undo the migrations after <migration>
    python3 migrate.py back initial       # Undo all migrations
    python3 migrate.py backfill           # Fill the rollups with the existing data, once after they were added

`backfill` fills the rollups (continuous aggregates) with the data, that is older than their refresh window, which
TimescaleDB keeps up to date by itself. It refreshes them one week at a time, the rollups built on other rollups last.

`forward` applies the enabled migrations only. The ones shipped disabled (ENABLED = False in their module) are listed
by `status` and checked by a dry run after `forward`, that only logs the issues. `forward --dry-run` checks all of them.

It connects to the database of the logger (DATABASE_HOST, DATABASE_NAME) with the login, that owns the schema
(MIGRATION_DATABASE_USER, MIGRATION_DATABASE_PASSWORD), read like the settings of the logger.
"""

import argparse
import asyncio
import logging
import sys
from datetime import datetime, timedelta

import asyncpg

from logger_settings import DatabaseServerSettings, MigrationLoginSettings
from schema_migrations import (
    MIGRATIONS_PATH,
    MigrationError,
    current_migration,
    describe_database_error,
    disabled_migrations,
    latest_migration,
    migrate,
    migrate_back,
)
from settings_sources import SettingsError, load_settings
from typedefs import DatabaseParams

# The name of the target of `back`, that stands for the schema before the first migration
INITIAL = "initial"
# The time in seconds the database has to close the connection
CLOSE_TIMEOUT = 5
# The part of its source, that `backfill` refreshes a rollup with at a time, so that years of data are not refreshed in
# a single, long transaction, and the progress can be logged
BACKFILL_WINDOW = timedelta(days=7)

HAS_TIMESCALEDB_QUERY = "SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')"
# The continuous aggregates and the hypertable each one is computed from: a table, or the hypertable, that holds the
# data of another continuous aggregate
CONTINUOUS_AGGREGATES_QUERY = """
    SELECT
        format('%I.%I', view_schema, view_name) AS name,
        format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) AS materialization,
        format('%I.%I', hypertable_schema, hypertable_name) AS source
    FROM timescaledb_information.continuous_aggregates
"""
# The start of the oldest chunk of a hypertable, i.e. of its data
SOURCE_START_QUERY = """
    SELECT min(range_start) FROM timescaledb_information.chunks
    WHERE format('%I.%I', hypertable_schema, hypertable_name) = $1
"""
# Cannot run in a transaction. An end of NULL refreshes up to the latest data.
REFRESH_STATEMENT = "CALL refresh_continuous_aggregate($1::regclass, $2::timestamptz, $3::timestamptz)"


def parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description="Show or change the schema version of the sensor data database.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="show the migration the database is at, and the one of this version")
    forward = commands.add_parser("forward", help="apply the new migrations")
    back = commands.add_parser("back", help="undo the migrations after the given one")
    back.add_argument("target", help=f"the name of the migration to go back to, or '{INITIAL}' to undo all migrations")
    commands.add_parser(
        "backfill", help="fill the rollups with the existing data, once after the migration, that adds them"
    )
    for command in (forward, back):
        command.add_argument(
            "--dry-run",
            action="store_true",
            help="run the migrations in a transaction, that is aborted, and log the issues, without changing anything",
        )
    return parser.parse_args(argv)


def _refresh_order(aggregates: list[asyncpg.Record]) -> list[asyncpg.Record]:
    """Sort the continuous aggregates, so that each one comes after the one it is computed from."""
    by_materialization = {aggregate["materialization"]: aggregate for aggregate in aggregates}

    def depth(aggregate: asyncpg.Record) -> int:
        levels = 0
        while aggregate["source"] in by_materialization:
            aggregate = by_materialization[aggregate["source"]]
            levels += 1
        return levels

    return sorted(aggregates, key=lambda aggregate: (depth(aggregate), aggregate["name"]))


def _windows(start: datetime, end: datetime) -> list[tuple[datetime, datetime | None]]:
    """Split the time from `start` on into windows of BACKFILL_WINDOW. The last one is open, up to the latest data."""
    windows: list[tuple[datetime, datetime | None]] = []
    while start + BACKFILL_WINDOW < end:
        windows.append((start, start + BACKFILL_WINDOW))
        start += BACKFILL_WINDOW
    windows.append((start, None))
    return windows


async def backfill(connection: asyncpg.Connection) -> None:
    """
    Fill the continuous aggregates with all the data of their sources, one window of BACKFILL_WINDOW at a time. Each
    aggregate is refreshed after the one it is computed from. It is safe to run again, and the logger may keep writing
    meanwhile.
    """
    logger = logging.getLogger(__name__)
    if not await connection.fetchval(HAS_TIMESCALEDB_QUERY):
        logger.info("The timescaledb extension is not installed, so there are no rollups to fill.")
        return
    aggregates = _refresh_order(await connection.fetch(CONTINUOUS_AGGREGATES_QUERY))
    if not aggregates:
        logger.info("There are no rollups to fill. They are added by a migration.")
        return
    for aggregate in aggregates:
        start = await connection.fetchval(SOURCE_START_QUERY, aggregate["source"])
        if start is None:
            logger.info("There is no data to fill %s with.", aggregate["name"])
            continue
        windows = _windows(start, await connection.fetchval("SELECT now()"))
        for number, (window_start, window_end) in enumerate(windows, start=1):
            await connection.execute(REFRESH_STATEMENT, aggregate["name"], window_start, window_end)
            logger.info(
                "Filled %s up to %s (%i of %i).",
                aggregate["name"],
                "the latest data" if window_end is None else f"{window_end:%Y-%m-%d %H:%M %Z}",
                number,
                len(windows),
            )


async def run(arguments: argparse.Namespace, parameters: DatabaseParams) -> None:
    """
    Run the command on the sensor data database.

    The command timeout of the logger only limits connecting. A migration may take much longer than writing data, e.g.
    to create an index on a large table, and the lock is waited for as long as another migrate.py holds it.
    """
    connection = await asyncpg.connect(
        host=parameters.host[0],
        port=parameters.host[1],
        user=parameters.username,
        password=parameters.password,
        database=parameters.database,
        timeout=parameters.command_timeout,
    )
    try:
        if arguments.command == "status":
            current = await current_migration(connection)
            print(f"The sensor data database is at: {current or INITIAL}")
            print(f"This version of the logger uses: {latest_migration(MIGRATIONS_PATH) or INITIAL}")
            # The names start with the time, so they sort in the order the migrations are applied
            for name in disabled_migrations(MIGRATIONS_PATH):
                if current is None or name > current:
                    print(f"Pending, but not enabled yet: {name}")
        elif arguments.command == "forward":
            await migrate(connection, path=MIGRATIONS_PATH, dry_run=arguments.dry_run)
        elif arguments.command == "backfill":
            await backfill(connection)
        else:
            target = None if arguments.target == INITIAL else arguments.target
            await migrate_back(connection, target=target, path=MIGRATIONS_PATH, dry_run=arguments.dry_run)
    finally:
        try:
            await connection.close(timeout=CLOSE_TIMEOUT)
        except TimeoutError:
            # asyncpg has dropped the connection. This must not replace the error, that got us here.
            pass


def main(argv: list[str] | None = None) -> int:
    """
    Run the command given on the command line.

    Returns
    -------
    int
        The exit code: 0 on success, 1 on an error
    """
    arguments = parse_arguments(argv)
    logging.basicConfig(format="%(levelname)-8s %(message)s", level=logging.INFO)
    try:
        server, login = load_settings(DatabaseServerSettings, MigrationLoginSettings)
    except SettingsError as exc:
        # The message names the variables, but not their values, which might be secrets
        logging.error("%s", exc)
        return 1
    parameters = login.parameters(server)
    try:
        asyncio.run(run(arguments, parameters))
    except MigrationError as exc:
        logging.error("%s", exc)
        return 1
    except (asyncpg.exceptions.PostgresError, asyncpg.exceptions.InterfaceError, OSError) as exc:
        logging.error("%s", describe_database_error(exc, parameters.host))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
