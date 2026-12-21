"""
Tests of the dry run of the migrations (`migrate.py forward --dry-run`, `back --dry-run`) against a real PostgreSQL, see
"Tests" in the README. A dry run runs the migrations in a transaction, that is aborted, and reports the issues.
"""

import asyncio
import logging
from pathlib import Path

import asyncpg
import pytest

from schema_migrations import LOCK_KEY, MigrationError, current_migration, migrate, migrate_back
from tests.helpers import (
    ADD_GADGETS,
    ADD_LABEL,
    POSTGRES_TIMEOUT,
    advisory_locks,
    columns,
    gadget_migrations,
    lost_connection_migration,
    migration_log,
    run_with_connection,
    write_migration,
)

# A migration, that needs the column added by ADD_LABEL
NEEDS_LABEL = "2026-01-03T000000Z_fill_gadget_label"
BROKEN = "2026-01-03T000000Z_broken"


async def nothing_was_changed(conn: asyncpg.Connection) -> None:
    """Check, that a dry run of the gadget migrations on an empty database left it unchanged."""
    assert not await columns(conn, "gadgets")
    assert not await columns(conn, "schema_migrations")  # Not even the migration log was created
    assert not await advisory_locks(conn)
    assert await current_migration(conn) is None


def test_a_dry_run_changes_nothing(postgres_database, tmp_path, caplog):
    """A dry run applies the migrations in a transaction, that is aborted, and does not record them."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        with caplog.at_level(logging.INFO):
            await migrate(conn, path=path, dry_run=True)

        await nothing_was_changed(conn)
        assert not conn.is_in_transaction()

    run_with_connection(postgres_database, scenario)

    assert caplog.messages == [
        f"Dry run: Migrating the sensor data database forward: {ADD_GADGETS}.",
        f"Dry run: Migrating the sensor data database forward: {ADD_LABEL}.",
        "Dry run: The migrations would succeed. Nothing was changed.",
    ]


def test_a_dry_run_runs_the_migrations_on_top_of_each_other(postgres_database, tmp_path):
    """The later migrations of a dry run see the changes of the earlier ones, like in a real run."""
    path = gadget_migrations(tmp_path)
    write_migration(
        path,
        NEEDS_LABEL,
        """
        async def forward(connection):
            await connection.execute("INSERT INTO gadgets (id, label) VALUES (1, 'Gadget 1')")
        """,
    )

    run_with_connection(postgres_database, lambda conn: migrate(conn, path=path, dry_run=True))

    run_with_connection(postgres_database, nothing_was_changed)


def test_a_dry_run_reports_a_failing_migration(postgres_database, tmp_path, caplog):
    """
    A migration, that would fail, is reported with the error of the database. The changes of the migrations before it
    are undone as well.
    """
    path = gadget_migrations(tmp_path)
    write_migration(
        path,
        BROKEN,
        """
        async def forward(connection):
            await connection.execute("INSERT INTO gadgets (id) VALUES (1), (1)")
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(MigrationError) as error:
            await migrate(conn, path=path, dry_run=True)

        assert str(error.value) == (
            f"Dry run: Migrating forward {BROKEN} would fail: UniqueViolationError: duplicate key value violates"
            ' unique constraint "gadgets_pkey"\nDETAIL:  Key (id)=(1) already exists. Nothing was changed.'
        )
        await nothing_was_changed(conn)
        assert not conn.is_in_transaction()

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, scenario)

    assert "Dry run: The migrations would succeed. Nothing was changed." not in caplog.messages


def test_a_dry_run_does_not_run_the_steps_after_the_transaction(postgres_database, tmp_path, caplog):
    """The steps after the commit cannot be undone, so a dry run only says, that they are not run."""
    write_migration(
        tmp_path,
        ADD_GADGETS,
        """
        async def forward(connection):
            await connection.execute("CREATE TABLE gadgets (id integer)")

        async def after_forward(connection):
            raise AssertionError("A dry run must not run the steps after the commit")
        """,
    )

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, lambda conn: migrate(conn, path=tmp_path, dry_run=True))

    run_with_connection(postgres_database, nothing_was_changed)
    assert (
        f"Dry run: The steps of {ADD_GADGETS} after its transaction are not run, e.g. refreshing a continuous"
        " aggregate." in caplog.messages
    )


def test_a_dry_run_of_a_database_that_is_up_to_date(postgres_database, tmp_path, caplog):
    """There is nothing to check."""
    path = gadget_migrations(tmp_path)
    run_with_connection(postgres_database, lambda conn: migrate(conn, path=path))

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, lambda conn: migrate(conn, path=path, dry_run=True))

    assert caplog.messages == ["Dry run: The sensor data database is up to date."]


def test_a_dry_run_checks_the_new_migrations_only(postgres_database, tmp_path, caplog):
    """A dry run of a database, that was migrated before, checks the migrations, that were not applied yet."""
    path = gadget_migrations(tmp_path)
    (path / f"{ADD_LABEL}.py").rename(tmp_path / "later.txt")
    run_with_connection(postgres_database, lambda conn: migrate(conn, path=path))
    (tmp_path / "later.txt").rename(path / f"{ADD_LABEL}.py")

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, lambda conn: migrate(conn, path=path, dry_run=True))

    assert caplog.messages[0] == f"Dry run: Migrating the sensor data database forward: {ADD_LABEL}."
    assert run_with_connection(postgres_database, migration_log) == [(ADD_GADGETS, True, "forward")]


def test_a_dry_run_does_not_take_the_lock(postgres_database, tmp_path):
    """A dry run changes nothing, so it does not wait for another instance, that migrates the database."""
    path = gadget_migrations(tmp_path)

    async def scenario() -> None:
        holder, checker = [await asyncpg.connect(postgres_database, timeout=POSTGRES_TIMEOUT) for _ in range(2)]
        try:
            await holder.execute("SELECT pg_advisory_lock($1)", LOCK_KEY)
            await asyncio.wait_for(migrate(checker, path=path, dry_run=True), POSTGRES_TIMEOUT)
            assert await advisory_locks(holder) == [(True,)]
        finally:
            await holder.close()
            await checker.close()

    asyncio.run(scenario())


def test_a_lost_connection_during_a_dry_run(postgres_database, tmp_path):
    """
    The database aborts the transaction of a dry run, whose connection is lost. Nothing is changed. The error of the
    connection is raised, because it is not an issue of the migration.
    """
    lost_connection_migration(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(asyncpg.exceptions.ConnectionDoesNotExistError):
            await migrate(conn, path=tmp_path, dry_run=True)
        assert conn.is_closed()

    run_with_connection(postgres_database, scenario)

    run_with_connection(postgres_database, nothing_was_changed)


def test_a_dry_run_of_a_rollback_changes_nothing(postgres_database, tmp_path, caplog):
    """A rollback can be checked as well. It undoes the migrations in a transaction, that is aborted."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)
        caplog.clear()

        with caplog.at_level(logging.INFO):
            await migrate_back(conn, target=None, path=path, dry_run=True)

        assert await columns(conn, "gadgets") == ["id", "label"]
        assert await migration_log(conn) == [(ADD_GADGETS, False, "forward"), (ADD_LABEL, True, "forward")]

    run_with_connection(postgres_database, scenario)

    assert caplog.messages == [
        f"Dry run: Migrating the sensor data database backward: {ADD_LABEL}.",
        f"Dry run: Migrating the sensor data database backward: {ADD_GADGETS}.",
        "Dry run: The migrations would succeed. Nothing was changed.",
    ]


def test_a_dry_run_reports_a_failing_rollback(postgres_database, tmp_path):
    """A rollback, that would fail, is reported, and nothing is changed."""
    write_migration(
        tmp_path,
        ADD_GADGETS,
        """
        async def backward(connection):
            await connection.execute("DROP TABLE gadgets")
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)

        with pytest.raises(
            MigrationError,
            match=rf'^Dry run: Migrating backward {ADD_GADGETS} would fail: UndefinedTableError: table "gadgets"',
        ):
            await migrate_back(conn, target=None, path=tmp_path, dry_run=True)

        assert await current_migration(conn) == ADD_GADGETS

    run_with_connection(postgres_database, scenario)


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_rollback_to_a_newer_migration_is_refused(dry_run, postgres_database, tmp_path):
    """The checks of the target apply to a dry run as well."""
    path: Path = gadget_migrations(tmp_path)

    with pytest.raises(MigrationError, match=f"at the initial schema, which is older than {ADD_LABEL}"):
        run_with_connection(
            postgres_database, lambda conn: migrate_back(conn, target=ADD_LABEL, path=path, dry_run=dry_run)
        )
