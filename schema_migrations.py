"""
The schema migrations of the sensor data database.

The migrations are the modules in `migrations/` at the root of the repository, named `<YYYY-MM-DDTHHMMSSZ>_<name>.py`
after the time they were written in ISO 8601 (UTC). They are applied in the order of their names by `migrate()`: by the
logger at startup with the migration login, if it is set, or by `migrate.py`. The workers of the logger, that write the
data, only check, that the database is at the schema they were written for, see `check_schema()`.

Each migration module defines two coroutine functions, that take an asyncpg connection:

    async def forward(connection) -> None: ...
    async def backward(connection) -> None: ...

A migration runs in a transaction of its own, which the runner opens. PostgreSQL changes the schema in a transaction as
well, so a migration, that fails, leaves no trace. The migration log in the table `schema_migrations` is written in the
same transaction, so a migration is either applied and recorded, or neither. Some statements cannot run in a
transaction, e.g. `CALL refresh_continuous_aggregate()` of TimescaleDB or `CREATE INDEX CONCURRENTLY`. A migration runs
them in the optional coroutine functions `after_forward(connection)` and `after_backward(connection)`, which are called
after the commit. They must be safe to call again: `after_forward()` of the current migration is called again, each time
`migrate()` runs, in case it was interrupted before it was done.

While migrating, the runner holds a PostgreSQL advisory lock, so that only one instance migrates the database at a
time. The database releases it, if the connection is lost. A lost connection is raised as the error of asyncpg, not as a
`MigrationError`: the database rolled back the migration, that was running, so the caller may connect again and migrate
again.

A dry run (`migrate.py forward --dry-run`, `back --dry-run`) runs the migrations in a single transaction, that is
aborted, and reports the issues they find, without changing the database, see `_dry_run()`.

A release can ship a migration disabled, by setting `ENABLED = False` in its module. It is not applied, and the logger
keeps using the schema of the last enabled migration. Instead, `migrate()` warns, that the migration is pending, and
runs a dry run of it, that only logs the issues it finds. A later release enables it. The migrations are applied in
order, so a disabled migration must not be followed by an enabled one.
"""

import importlib.util
import inspect
import logging
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Any

import asyncpg

MIGRATIONS_PATH = Path(__file__).resolve().parent / "migrations"
LOG_TABLE = "schema_migrations"
# The key of the advisory lock held while migrating. Advisory locks are local to a database, so the key only has to
# differ from the other advisory locks taken in the sensor data database. It is "krakenDB" as a big-endian integer.
LOCK_KEY = int.from_bytes(b"krakenDB", "big")
# The name of a migration: the time it was written (UTC) in ISO 8601, e.g. 2026-01-01T120000Z, and what it changes
MIGRATION_NAME = re.compile(r"^(?P<time>\d{4}-\d{2}-\d{2}T\d{6}Z)_\w+$")
MIGRATION_TIME_FORMAT = "%Y-%m-%dT%H%M%SZ"

# The migration log: one row per migration step, the last one is the current one. `name` is NULL, if the database was
# migrated back to the schema before the first migration. Everybody may read the log, it only holds the names of the
# migrations, so that the logger can check the schema with its minimal login.
CREATE_LOG_TABLE = f"""
    CREATE TABLE IF NOT EXISTS {LOG_TABLE} (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        name text,
        is_current boolean NOT NULL,
        direction text NOT NULL CHECK (direction IN ('forward', 'backward')),
        applied_at timestamp with time zone NOT NULL DEFAULT now()
    );
    CREATE UNIQUE INDEX IF NOT EXISTS {LOG_TABLE}_is_current_key ON {LOG_TABLE} (is_current) WHERE is_current;
    GRANT SELECT ON {LOG_TABLE} TO PUBLIC;
"""


# What to do, if the database is at an older schema than the logger needs
MIGRATE_ADVICE = (
    "Set the migration login (MIGRATION_DATABASE_USER and MIGRATION_DATABASE_PASSWORD) and restart the logger, which"
    " applies the migrations, or run `python3 migrate.py forward`."
)


class MigrationError(Exception):
    """Raised, if the database cannot be migrated, e.g. because a migration fails."""


class SchemaVersionError(Exception):
    """Raised by `check_schema()`, if the database is not at the schema of this version of the logger."""


def describe_database_error(exc: Exception, host: tuple[str, int]) -> str:
    """
    Describe an error of the connection to the database with the migration login or of a query, without a traceback,
    like the logger does.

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


@dataclass(frozen=True)
class Migration:
    """A migration of the sensor data database, loaded from its module."""

    name: str
    forward: Callable[[asyncpg.Connection], Awaitable[None]]
    backward: Callable[[asyncpg.Connection], Awaitable[None]]
    after_forward: Callable[[asyncpg.Connection], Awaitable[None]] | None = None
    after_backward: Callable[[asyncpg.Connection], Awaitable[None]] | None = None
    # False, if the module sets ENABLED = False: the migration is shipped, but not applied yet
    enabled: bool = True


def _is_migration_name(name: str) -> bool:
    """Return whether the name starts with a valid time in ISO 8601 (UTC), followed by what the migration changes."""
    match = MIGRATION_NAME.match(name)
    if match is None:
        return False
    try:
        datetime.strptime(match["time"], MIGRATION_TIME_FORMAT)
    except ValueError:  # E.g. the 13th month
        return False
    return True


def migration_names(path: Path = MIGRATIONS_PATH) -> list[str]:
    """
    Return the names of the migrations in the order they are applied. Modules, whose names start with an underscore,
    like the template, are skipped.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of str
        The names of the modules without the suffix

    Raises
    ------
    MigrationError
        If the name of a module is not `<YYYY-MM-DDTHHMMSSZ>_<name>.py`, because it would be applied out of order
    """
    names = sorted(module_path.stem for module_path in path.glob("[!_]*.py"))
    for name in names:
        if not _is_migration_name(name):
            raise MigrationError(
                f"The name of the migration {name}.py does not start with the time it was written in ISO 8601"
                " (UTC), e.g. 2026-01-01T120000Z_add_label_index.py."
            )
    return names


def load_migration(path: Path, name: str) -> Migration:
    """
    Load a migration from its module.

    Parameters
    ----------
    path: Path
        The directory of the migration modules
    name: str
        The name of the module without the suffix

    Returns
    -------
    Migration
        The migration

    Raises
    ------
    MigrationError
        If the module does not define the migration functions, or ENABLED is not a bool
    """
    spec = importlib.util.spec_from_file_location(f"kraken_migrations.{name}", path / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module: ModuleType = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def function(function_name: str, required: bool) -> Any:
        value = getattr(module, function_name, None)
        if value is None and not required:
            return None
        if not inspect.iscoroutinefunction(value):
            raise MigrationError(f"The migration {name} does not define the coroutine function {function_name}().")
        return value

    enabled = getattr(module, "ENABLED", True)
    if not isinstance(enabled, bool):
        raise MigrationError(f"The migration {name} sets ENABLED to {enabled!r}, but it must be True or False.")
    return Migration(
        name=name,
        forward=function("forward", True),
        backward=function("backward", True),
        after_forward=function("after_forward", False),
        after_backward=function("after_backward", False),
        enabled=enabled,
    )


def load_migrations(path: Path = MIGRATIONS_PATH) -> list[Migration]:
    """
    Load the migrations in the order they are applied.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of Migration
        The migrations

    Raises
    ------
    MigrationError
        If the name of a module is invalid, a module does not define the migration functions, or an enabled migration
        follows a disabled one
    """
    migrations = [load_migration(path, name) for name in migration_names(path)]
    for previous, migration in zip(migrations, migrations[1:]):
        if migration.enabled and not previous.enabled:
            raise MigrationError(
                f"The migration {migration.name} is enabled, but follows the disabled migration {previous.name}. The"
                f" migrations are applied in order, so enable {previous.name} as well, or disable {migration.name}."
            )
    return migrations


def latest_migration(path: Path = MIGRATIONS_PATH) -> str | None:
    """
    Return the name of the last enabled migration of this version of the logger, i.e. the schema version it writes to.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    str or None
        The name of the last enabled migration, or None if there are none

    Raises
    ------
    MigrationError
        If the migrations cannot be loaded, see `load_migrations()`
    """
    enabled = [migration.name for migration in load_migrations(path) if migration.enabled]
    return enabled[-1] if enabled else None


def disabled_migrations(path: Path = MIGRATIONS_PATH) -> list[str]:
    """
    Return the names of the migrations, that this version of the logger ships disabled, in the order they are applied.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of str
        The names of the disabled migrations

    Raises
    ------
    MigrationError
        If the migrations cannot be loaded, see `load_migrations()`
    """
    return [migration.name for migration in load_migrations(path) if not migration.enabled]


async def current_migration(connection: asyncpg.Connection) -> str | None:
    """
    Return the name of the last migration applied to the database. Do not call it in a transaction: if there is no
    migration log, the query fails, which would abort the transaction.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database

    Returns
    -------
    str or None
        The name of the migration, or None if the database was never migrated or migrated back to the schema before the
        first migration
    """
    try:
        record = await connection.fetchrow(f"SELECT name FROM {LOG_TABLE} WHERE is_current")
    except asyncpg.exceptions.UndefinedTableError:
        return None
    return None if record is None else record["name"]


async def check_schema(connection: asyncpg.Connection, path: Path = MIGRATIONS_PATH) -> None:
    """
    Make sure, that the database is at the schema of this version of the logger, i.e. at its last enabled migration.
    The logger does not write to a database with another schema.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database
    path: Path
        The directory of the migration modules

    Raises
    ------
    SchemaVersionError
        If the database is at another schema. The message tells what to do.
    MigrationError
        If the migrations cannot be loaded, see `load_migrations()`
    """
    names = [migration.name for migration in load_migrations(path)]
    expected = latest_migration(path)
    current = await current_migration(connection)
    if current == expected:
        return
    needed = expected or "the initial schema"
    if current is None:
        raise SchemaVersionError(
            f"The database was not migrated yet, but this version of the logger needs the schema {needed}."
            f" {MIGRATE_ADVICE}"
        )
    if current not in names:
        raise SchemaVersionError(
            f"The database was migrated to the schema {current}, which is unknown to this version of the logger. It"
            f" needs {needed}. The database was probably migrated by a newer version. Update the logger."
        )
    if expected is None or names.index(current) > names.index(expected):
        raise SchemaVersionError(
            f"The database was migrated to the schema {current}, which this version of the logger does not enable yet."
            f" It needs {needed}. The database was probably migrated by a newer version. Update the logger, or migrate"
            f" the database back with `python3 migrate.py back {expected or 'initial'}`."
        )
    raise SchemaVersionError(
        f"The database is at the schema {current}, but this version of the logger needs the newer schema {needed}."
        f" {MIGRATE_ADVICE}"
    )


@asynccontextmanager
async def migration_lock(connection: asyncpg.Connection) -> AsyncIterator[None]:
    """
    Hold the advisory lock of the migrations, so that only one instance migrates the database at a time. Two
    instances started at the same time would otherwise apply the same migration twice. The lock belongs to the session,
    so the database releases it, if the connection is lost.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database
    """
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_KEY):
        logging.getLogger(__name__).info(
            "Waiting for another instance of the logger or migrate.py to finish migrating the sensor data database."
        )
        await connection.execute("SELECT pg_advisory_lock($1)", LOCK_KEY)
    try:
        yield
    finally:
        try:
            await connection.execute("SELECT pg_advisory_unlock($1)", LOCK_KEY)
        except (asyncpg.exceptions.ConnectionDoesNotExistError, asyncpg.exceptions.InterfaceError):
            # The connection was lost, and the database released the lock with the session. Whether asyncpg already
            # knows, depends on when the reply of the server arrives, so the error is not checked beforehand.
            pass


@asynccontextmanager
async def _transaction(connection: asyncpg.Connection, *, commit: bool) -> AsyncIterator[None]:
    """
    Run the block in a transaction, then commit it, or roll it back with `commit=False`. A transaction, whose block
    fails, is rolled back. Unlike `connection.transaction()` of asyncpg, the error of a lost connection is raised as it
    is: asyncpg replaces it by an InterfaceError, because it cannot roll the transaction back on a closed connection.
    The database has rolled it back with the session.
    """
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield
    except BaseException:
        if not connection.is_closed():
            await transaction.rollback()
        raise
    if commit:
        await transaction.commit()
    else:
        await transaction.rollback()


async def _record(connection: asyncpg.Connection, name: str | None, direction: str) -> None:
    """Record the migration, that the database was migrated to, as the current one, in the current transaction."""
    await connection.execute(f"UPDATE {LOG_TABLE} SET is_current = false WHERE is_current")
    await connection.execute(
        f"INSERT INTO {LOG_TABLE} (name, is_current, direction) VALUES ($1, true, $2)", name, direction
    )


def _position(migrations: list[Migration], name: str | None) -> int:
    """Return the number of migrations applied, if `name` is the current one, or raise if it is unknown."""
    if name is None:
        return 0
    for index, migration in enumerate(migrations):
        if migration.name == name:
            return index + 1
    raise MigrationError(
        f"The sensor data database was migrated to {name}, which is unknown to this version of the logger. It was"
        " probably migrated by a newer version. Update the logger or migrate the database back with that version."
    )


def _describe(exc: Exception) -> str:
    """Describe the error of a migration. The type tells e.g. a missing privilege from a constraint violation."""
    return str(exc) if isinstance(exc, MigrationError) else f"{type(exc).__name__}: {exc}"


async def _run_after(
    connection: asyncpg.Connection,
    migration: Migration,
    after: Callable[[asyncpg.Connection], Awaitable[None]],
    direction: str,
) -> None:
    """Run the steps of a migration, that cannot run in a transaction, after its transaction was committed."""
    try:
        await after(connection)
    except Exception as exc:
        if connection.is_closed():
            raise  # The next run of migrate() runs after_forward() again
        if direction == "forward":
            advice = (
                "Fix the cause and restart the logger or run `python3 migrate.py forward`, which runs after_forward()"
                " again."
            )
        else:
            advice = "Fix the cause and finish the steps of after_backward() by hand."
        raise MigrationError(
            f"The migration {migration.name} was applied {direction}, but its after_{direction}() failed:"
            f" {_describe(exc)}. {advice}"
        ) from exc


async def _run_step(
    connection: asyncpg.Connection, migration: Migration, *, backward: bool, recorded: str | None
) -> None:
    """
    Apply a migration forward or backward in a transaction, that also records `recorded` as the current migration,
    then run its steps outside of the transaction.
    """
    direction = "backward" if backward else "forward"
    logging.getLogger(__name__).info("Migrating the sensor data database %s: %s.", direction, migration.name)
    step = migration.backward if backward else migration.forward
    try:
        async with _transaction(connection, commit=True):
            await step(connection)
            await _record(connection, recorded, direction)
    except Exception as exc:
        if connection.is_closed():
            raise  # Not a failed migration: the database rolled it back with the session
        raise MigrationError(f"Cannot migrate {direction} {migration.name}: {_describe(exc)}") from exc
    after = migration.after_backward if backward else migration.after_forward
    if after is not None:
        await _run_after(connection, migration, after, direction)


async def _dry_run(connection: asyncpg.Connection, steps: list[tuple[Migration, bool]]) -> None:
    """
    Run the migration steps in a single transaction, then abort it, so that nothing is changed. The later steps see the
    changes of the earlier ones. The steps after the commit (`after_forward()`, `after_backward()`) are not run, because
    they cannot be undone, and the migration log and the lock are not written either.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database. It must not be in a transaction.
    steps: list of tuple of Migration and bool
        The migrations and whether each one is undone (True) or applied (False), in the order they would run

    Raises
    ------
    MigrationError
        If a step fails. The error names the step and the reason.
    """
    logger = logging.getLogger(__name__)
    async with _transaction(connection, commit=False):
        for migration, backward in steps:
            direction = "backward" if backward else "forward"
            logger.info("Dry run: Migrating the sensor data database %s: %s.", direction, migration.name)
            try:
                await (migration.backward if backward else migration.forward)(connection)
            except Exception as exc:
                if connection.is_closed():
                    raise  # Not an issue of the migration
                raise MigrationError(
                    f"Dry run: Migrating {direction} {migration.name} would fail: {_describe(exc).rstrip('.')}."
                    " Nothing was changed."
                ) from exc
            if (migration.after_backward if backward else migration.after_forward) is not None:
                logger.info(
                    "Dry run: The steps of %s after its transaction are not run, e.g. refreshing a continuous"
                    " aggregate.",
                    migration.name,
                )
    logger.info("Dry run: The migrations would succeed. Nothing was changed.")


async def _prepare(connection: asyncpg.Connection, migrations: list[Migration]) -> int:
    """
    Create the migration log, if it is missing, and return the number of migrations applied. Call it while holding the
    lock.
    """
    async with _transaction(connection, commit=True):
        await connection.execute(CREATE_LOG_TABLE)
    return _position(migrations, await current_migration(connection))


async def _dry_run_disabled(connection: asyncpg.Connection, pending: list[Migration]) -> None:
    """
    Warn, that the disabled migrations are pending, and run a dry run of them. Its issues are only logged: the database
    stays at the last enabled migration either way.
    """
    logger = logging.getLogger(__name__)
    for migration in pending:
        logger.warning(
            "The migration %s is pending, but not enabled in this version of the logger yet. Running a dry run of it.",
            migration.name,
        )
    try:
        await _dry_run(connection, [(migration, False) for migration in pending])
    except MigrationError as exc:
        logger.error("%s Fix the issue before the migration is enabled.", exc)


async def migrate(connection: asyncpg.Connection, *, path: Path = MIGRATIONS_PATH, dry_run: bool = False) -> None:
    """
    Apply the enabled migrations, that were not applied to the database yet, in the order of their names. Each
    migration runs in a transaction of its own, so a migration, that fails, leaves the database at the previous
    migration. Then warn about the disabled migrations, that are pending, and run a dry run of them, that only logs the
    issues it finds.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database with the login, that owns the schema. It must not be in a transaction.
    path: Path
        The directory of the migration modules
    dry_run: bool
        Only check, whether the pending migrations, enabled or not, would succeed, and log the issues, without changing
        the database. See `_dry_run()`.

    Raises
    ------
    MigrationError
        If the database was migrated by a newer version of the logger, or if an enabled migration fails. Not, if the
        dry run of the disabled migrations finds an issue, unless `dry_run` is set.
    """
    logger = logging.getLogger(__name__)
    migrations = load_migrations(path)
    enabled = [migration for migration in migrations if migration.enabled]
    if dry_run:
        applied = _position(migrations, await current_migration(connection))
        if applied == len(migrations):
            logger.info("Dry run: The sensor data database is up to date.")
            return
        await _dry_run(connection, [(migration, False) for migration in migrations[applied:]])
        return
    async with migration_lock(connection):
        applied = await _prepare(connection, migrations)
        if applied > len(enabled):
            raise MigrationError(
                f"The sensor data database is at {migrations[applied - 1].name}, which this version of the logger does"
                " not enable yet. It was probably migrated by a newer version. Update the logger, or migrate the"
                f" database back with `python3 migrate.py back {enabled[-1].name if enabled else 'initial'}`."
            )
        if applied > 0:
            current = migrations[applied - 1]
            if current.after_forward is not None:
                # Finish the current migration, in case migrate.py was interrupted after its transaction was committed
                await _run_after(connection, current, current.after_forward, "forward")
        if applied == len(enabled):
            logger.info(
                "The sensor data database is up to date at %s.", enabled[-1].name if enabled else "the initial schema"
            )
        else:
            for migration in enabled[applied:]:
                await _run_step(connection, migration, backward=False, recorded=migration.name)
            logger.info("Migrated the sensor data database to %s.", enabled[-1].name)
    if len(migrations) > len(enabled):
        await _dry_run_disabled(connection, migrations[len(enabled) :])


async def _back_range(
    connection: asyncpg.Connection, migrations: list[Migration], target: str | None
) -> tuple[int, int]:
    """Return the number of migrations applied and the number to keep, when migrating back to `target`."""
    applied = _position(migrations, await current_migration(connection))
    keep = _position(migrations, target)
    if keep > applied:
        raise MigrationError(
            f"The sensor data database is at {migrations[applied - 1].name if applied else 'the initial schema'},"
            f" which is older than {target}. Run `python3 migrate.py forward` to migrate it forward."
        )
    return applied, keep


async def migrate_back(
    connection: asyncpg.Connection, *, target: str | None, path: Path = MIGRATIONS_PATH, dry_run: bool = False
) -> None:
    """
    Migrate the database back to the migration `target`, e.g. before going back to an older version of the logger. The
    migrations after it are undone in the reverse order, each in a transaction of its own.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database with the login, that owns the schema. It must not be in a transaction.
    target: str or None
        The name of the migration to go back to, or None for the schema before the first migration
    path: Path
        The directory of the migration modules
    dry_run: bool
        Only check, whether the migrations could be undone, and log the issues, without changing the database. See
        `_dry_run()`.

    Raises
    ------
    MigrationError
        If the database or the target is at a migration unknown to this version of the logger, if the target is newer
        than the database, or if a migration fails
    """
    logger = logging.getLogger(__name__)
    migrations = load_migrations(path)
    if target is not None and target not in {migration.name for migration in migrations}:
        raise MigrationError(f"The migration {target} is unknown to this version of the logger.")
    if dry_run:
        applied, keep = await _back_range(connection, migrations, target)
        await _dry_run(connection, [(migrations[index], True) for index in range(applied - 1, keep - 1, -1)])
        return
    async with migration_lock(connection):
        await _prepare(connection, migrations)
        applied, keep = await _back_range(connection, migrations, target)
        for index in range(applied - 1, keep - 1, -1):
            previous = migrations[index - 1].name if index > 0 else None
            await _run_step(connection, migrations[index], backward=True, recorded=previous)
        logger.info("The sensor data database is at %s.", target or "the initial schema")
