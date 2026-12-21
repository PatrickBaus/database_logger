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

`forward` applies the enabled migrations only. The ones shipped disabled (ENABLED = False in their module) are listed
by `status` and checked by a dry run after `forward`, that only logs the issues. `forward --dry-run` checks all of them.

It connects to the database of the logger (DATABASE_HOST, DATABASE_NAME) with the login, that owns the schema
(MIGRATION_DATABASE_USER, MIGRATION_DATABASE_PASSWORD), read like the settings of the logger.
"""

import argparse
import asyncio
import logging
import sys

import asyncpg

from logger_settings import DatabaseServerSettings, MigrationLoginSettings
from schema_migrations import (
    MIGRATIONS_PATH,
    MigrationError,
    current_migration,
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


def parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description="Show or change the schema version of the sensor data database.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="show the migration the database is at, and the one of this version")
    forward = commands.add_parser("forward", help="apply the new migrations")
    back = commands.add_parser("back", help="undo the migrations after the given one")
    back.add_argument("target", help=f"the name of the migration to go back to, or '{INITIAL}' to undo all migrations")
    for command in (forward, back):
        command.add_argument(
            "--dry-run",
            action="store_true",
            help="run the migrations in a transaction, that is aborted, and log the issues, without changing anything",
        )
    return parser.parse_args(argv)


def describe_database_error(exc: Exception, host: tuple[str, int]) -> str:
    """
    Describe an error of the connection to the database or of a query without a traceback, like the logger does.

    Parameters
    ----------
    exc: Exception
        The error raised by asyncpg or the socket
    host: tuple of str and int
        The host and port of the database

    Returns
    -------
    str
        The message
    """
    address = f"({host[0]}:{host[1]})"
    if isinstance(exc, asyncpg.exceptions.InvalidAuthorizationSpecificationError):
        # Includes a wrong password
        return (
            f"The database {address} rejected the login: {exc}. Check MIGRATION_DATABASE_USER and"
            " MIGRATION_DATABASE_PASSWORD."
        )
    if isinstance(exc, (asyncpg.exceptions.PostgresError, asyncpg.exceptions.InterfaceError)):
        return f"Database {address} error: {exc}."
    if isinstance(exc, ConnectionRefusedError):
        return f"Connection refused by database host {address}."
    if isinstance(exc, TimeoutError):
        return f"Connection to database host {address} timed out."
    return f"Socket error on the connection to the database {address}: {exc}."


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
