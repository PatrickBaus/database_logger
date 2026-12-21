"""
Tests of the migrations shipped disabled (`ENABLED = False`). They are not applied, but checked by a dry run, that only
logs the issues. The modules are tested without a database, the migrations against a real PostgreSQL, see "Tests" in
the README.
"""

import logging

import asyncpg
import pytest

from schema_migrations import (
    MIGRATIONS_PATH,
    MigrationError,
    SchemaVersionError,
    check_schema,
    current_migration,
    disabled_migrations,
    latest_migration,
    load_migration,
    load_migrations,
    migrate,
    migrate_back,
)
from tests.helpers import (
    ADD_GADGETS,
    ADD_LABEL,
    advisory_locks,
    columns,
    gadget_migrations,
    migration_log,
    run_with_connection,
    write_migration,
)

# A migration, that needs the column added by ADD_LABEL
ADD_ROW = "2026-01-03T000000Z_add_gadget"
ADD_ROW_BODY = """
async def forward(connection):
    await connection.execute("INSERT INTO gadgets (id, label) VALUES (1, 'Gadget 1')")

async def backward(connection):
    await connection.execute("DELETE FROM gadgets")
"""


def disable(path, name: str) -> None:
    """Ship the migration disabled."""
    module = path / f"{name}.py"
    module.write_text(module.read_text(encoding="utf-8") + "\nENABLED = False\n", encoding="utf-8")


def enable(path, name: str) -> None:
    """Enable the migration in a later release."""
    module = path / f"{name}.py"
    module.write_text(module.read_text(encoding="utf-8").replace("ENABLED = False", "ENABLED = True"), encoding="utf-8")


def disabled_label(tmp_path):
    """The gadget migrations, the second one shipped disabled."""
    path = gadget_migrations(tmp_path)
    disable(path, ADD_LABEL)
    return path


def log(caplog) -> list[tuple[int, str]]:
    """Return the level and the message of each record logged."""
    return [(record.levelno, record.getMessage()) for record in caplog.records]


PENDING = (
    logging.WARNING,
    f"The migration {ADD_LABEL} is pending, but not enabled in this version of the logger yet. Running a dry run of"
    " it.",
)

# ----------------------------------------------------------------------------------------------------------------------
# The modules
# ----------------------------------------------------------------------------------------------------------------------


def test_the_baseline_and_the_template_are_enabled():
    """The flag is optional: a migration is enabled, unless it says otherwise. The template sets it."""
    assert all(migration.enabled for migration in load_migrations())
    assert not disabled_migrations()
    assert load_migration(MIGRATIONS_PATH, "_template").enabled


def test_a_disabled_migration_is_loaded(tmp_path):
    """A disabled migration is loaded, but not the latest migration of the logger."""
    path = disabled_label(tmp_path)

    assert [migration.enabled for migration in load_migrations(path)] == [True, False]
    assert latest_migration(path) == ADD_GADGETS
    assert disabled_migrations(path) == [ADD_LABEL]


def test_all_migrations_disabled(tmp_path):
    """If all migrations are disabled, the logger uses the initial schema."""
    write_migration(tmp_path, ADD_GADGETS, "ENABLED = False")

    assert latest_migration(tmp_path) is None


@pytest.mark.parametrize("value", ["0", "'False'", "None"])
def test_the_flag_must_be_a_bool(value, tmp_path):
    """A flag, that is not a bool, is refused rather than guessed."""
    write_migration(tmp_path, ADD_GADGETS, f"ENABLED = {value}")

    with pytest.raises(MigrationError) as error:
        load_migrations(tmp_path)

    assert str(error.value) == f"The migration {ADD_GADGETS} sets ENABLED to {value}, but it must be True or False."


def test_an_enabled_migration_must_not_follow_a_disabled_one(tmp_path):
    """The migrations are applied in order, so an enabled one cannot be applied after one, that is not."""
    path = gadget_migrations(tmp_path)
    disable(path, ADD_GADGETS)

    with pytest.raises(MigrationError) as error:
        load_migrations(path)

    assert str(error.value) == (
        f"The migration {ADD_LABEL} is enabled, but follows the disabled migration {ADD_GADGETS}. The migrations are"
        f" applied in order, so enable {ADD_GADGETS} as well, or disable {ADD_LABEL}."
    )


# ----------------------------------------------------------------------------------------------------------------------
# Migrating a real database
# ----------------------------------------------------------------------------------------------------------------------


def test_a_disabled_migration_is_only_checked(postgres_database, tmp_path, caplog):
    """
    The enabled migrations are applied. The disabled one is pending: it is reported and checked by a dry run, that
    changes nothing. A later release enables it, and it is applied.
    """
    path = disabled_label(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        with caplog.at_level(logging.INFO):
            await migrate(conn, path=path)

        assert await columns(conn, "gadgets") == ["id"]
        assert await migration_log(conn) == [(ADD_GADGETS, True, "forward")]
        assert not await advisory_locks(conn)
        await check_schema(conn, path)  # The logger keeps using the schema of the last enabled migration

        enable(path, ADD_LABEL)
        await migrate(conn, path=path)

        assert await columns(conn, "gadgets") == ["id", "label"]
        assert await current_migration(conn) == ADD_LABEL

    run_with_connection(postgres_database, scenario)

    assert log(caplog) == [
        (logging.INFO, f"Migrating the sensor data database forward: {ADD_GADGETS}."),
        (logging.INFO, f"Migrated the sensor data database to {ADD_GADGETS}."),
        PENDING,
        (logging.INFO, f"Dry run: Migrating the sensor data database forward: {ADD_LABEL}."),
        (logging.INFO, "Dry run: The migrations would succeed. Nothing was changed."),
    ]


def test_a_disabled_migration_is_checked_on_each_run(postgres_database, tmp_path, caplog):
    """The dry run of a pending migration runs again, when the database is up to date."""
    path = disabled_label(tmp_path)
    run_with_connection(postgres_database, lambda conn: migrate(conn, path=path))
    caplog.clear()

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, lambda conn: migrate(conn, path=path))

    assert log(caplog)[:2] == [(logging.INFO, "The sensor data database is up to date."), PENDING]


def test_a_failing_dry_run_of_a_disabled_migration_is_only_logged(postgres_database, tmp_path, caplog):
    """
    A disabled migration, that would fail, is reported as an error. The enabled migrations are applied and the runner
    does not fail.
    """
    path = gadget_migrations(tmp_path)
    write_migration(
        path,
        "2026-01-03T000000Z_broken",
        """
        ENABLED = False

        async def forward(connection):
            await connection.execute("ALTER TABLE gadgets ADD COLUMN label text")
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        with caplog.at_level(logging.WARNING):
            await migrate(conn, path=path)

        assert await current_migration(conn) == ADD_LABEL

    run_with_connection(postgres_database, scenario)

    assert log(caplog) == [
        (
            logging.WARNING,
            "The migration 2026-01-03T000000Z_broken is pending, but not enabled in this version of the logger yet."
            " Running a dry run of it.",
        ),
        (
            logging.ERROR,
            'Dry run: Migrating forward 2026-01-03T000000Z_broken would fail: DuplicateColumnError: column "label" of'
            ' relation "gadgets" already exists. Nothing was changed. Fix the issue before the migration is enabled.',
        ),
    ]


def test_a_dry_run_checks_the_disabled_migrations_as_well(postgres_database, tmp_path, caplog):
    """`forward --dry-run` checks all pending migrations, enabled or not."""
    path = disabled_label(tmp_path)
    write_migration(path, ADD_ROW, ADD_ROW_BODY + "\nENABLED = False\n")

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, lambda conn: migrate(conn, path=path, dry_run=True))

    assert caplog.messages[-2:] == [
        f"Dry run: Migrating the sensor data database forward: {ADD_ROW}.",
        "Dry run: The migrations would succeed. Nothing was changed.",
    ]
    assert run_with_connection(postgres_database, current_migration) is None


def test_a_database_at_a_disabled_migration(postgres_database, tmp_path):
    """
    A database migrated by a newer version, that enabled the migration, is not migrated by this version, nor written
    to by the logger. It can be migrated back to the schema of this version.
    """
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)
        disable(path, ADD_LABEL)  # Like an older version

        with pytest.raises(MigrationError) as error:
            await migrate(conn, path=path)
        assert str(error.value) == (
            f"The sensor data database is at {ADD_LABEL}, which this version of the logger does not enable yet. It was"
            " probably migrated by a newer version. Update the logger, or migrate the database back with"
            f" `python3 migrate.py back {ADD_GADGETS}`."
        )
        with pytest.raises(SchemaVersionError) as schema_error:
            await check_schema(conn, path)
        assert str(schema_error.value) == (
            f"The database was migrated to the schema {ADD_LABEL}, which this version of the logger does not enable"
            f" yet. It needs {ADD_GADGETS}. The database was probably migrated by a newer version. Update the logger,"
            f" or migrate the database back with `python3 migrate.py back {ADD_GADGETS}`."
        )

        await migrate_back(conn, target=ADD_GADGETS, path=path)
        await check_schema(conn, path)

    run_with_connection(postgres_database, scenario)


def test_a_database_at_a_disabled_migration_without_enabled_ones(postgres_database, tmp_path):
    """Without an enabled migration, the logger needs the initial schema."""
    write_migration(tmp_path, ADD_GADGETS)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)
        disable(tmp_path, ADD_GADGETS)

        with pytest.raises(MigrationError, match=r"migrate the database back with `python3 migrate.py back initial`"):
            await migrate(conn, path=tmp_path)
        with pytest.raises(SchemaVersionError, match=r"It needs the initial schema\. .* back initial`\.$"):
            await check_schema(conn, tmp_path)

        await migrate_back(conn, target=None, path=tmp_path)
        await check_schema(conn, tmp_path)

    run_with_connection(postgres_database, scenario)
