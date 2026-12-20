"""
Tests of the runner of the schema migrations. The names and the modules of the migrations are tested without a database,
the migrations themselves against a real PostgreSQL with TimescaleDB, see "Tests" in the README.
"""

import asyncio
import logging
import shutil
from datetime import timedelta
from pathlib import Path
from textwrap import dedent

import asyncpg
import pytest

from schema_migrations import (
    LOCK_KEY,
    MIGRATIONS_PATH,
    MigrationError,
    SchemaVersionError,
    check_schema,
    current_migration,
    latest_migration,
    load_migration,
    load_migrations,
    migrate,
    migrate_back,
    migration_names,
)
from tests.helpers import POSTGRES_TIMEOUT, run_with_connection

BASELINE = "2026-12-20T233636Z_baseline"
ADD_GADGETS = "2026-01-01T000000Z_add_gadgets"
ADD_LABEL = "2026-01-02T000000Z_add_gadget_label"


def write_migration(path: Path, name: str, body: str = "") -> None:
    """Write a migration module with empty migration functions, that the definitions in `body` may replace."""
    defaults = "async def forward(connection):\n    pass\n\n\nasync def backward(connection):\n    pass\n"
    (path / f"{name}.py").write_text(defaults + "\n\n" + dedent(body), encoding="utf-8")


def gadget_migrations(path: Path) -> Path:
    """Write two migrations, that create the table `gadgets` and add a column to it."""
    write_migration(
        path,
        ADD_GADGETS,
        """
        async def forward(connection):
            await connection.execute("CREATE TABLE gadgets (id integer PRIMARY KEY)")

        async def backward(connection):
            await connection.execute("DROP TABLE gadgets")
        """,
    )
    write_migration(
        path,
        ADD_LABEL,
        """
        async def forward(connection):
            await connection.execute("ALTER TABLE gadgets ADD COLUMN label text")

        async def backward(connection):
            await connection.execute("ALTER TABLE gadgets DROP COLUMN label")
        """,
    )
    return path


async def migration_log(conn: asyncpg.Connection) -> list[tuple]:
    """Return the migration log: the name, whether it is current, and the direction of each step."""
    records = await conn.fetch("SELECT name, is_current, direction FROM schema_migrations ORDER BY id")
    return [tuple(record) for record in records]


async def columns(conn: asyncpg.Connection, table: str) -> list[str]:
    """Return the names of the columns of the table, an empty list, if there is no such table."""
    records = await conn.fetch(
        "SELECT column_name FROM information_schema.columns WHERE table_name = $1 ORDER BY ordinal_position", table
    )
    return [record["column_name"] for record in records]


async def advisory_locks(conn: asyncpg.Connection) -> list[tuple[bool]]:
    """Return the advisory locks taken or waited for in the database, as whether each was granted."""
    records = await conn.fetch(
        "SELECT granted FROM pg_locks WHERE locktype = 'advisory' AND database = "
        "(SELECT oid FROM pg_database WHERE datname = current_database())"
    )
    return [tuple(record) for record in records]


# ----------------------------------------------------------------------------------------------------------------------
# The names and modules of the migrations
# ----------------------------------------------------------------------------------------------------------------------


def test_the_migrations_of_the_logger():
    """The migrations of the logger have valid names and modules. The template is skipped."""
    names = migration_names()

    assert names[0] == BASELINE
    assert latest_migration() == names[-1]
    assert [migration.name for migration in load_migrations()] == names
    assert (MIGRATIONS_PATH / "_template.py").exists()


def test_the_template_is_a_valid_migration():
    """A migration copied from the template can be loaded."""
    migration = load_migration(MIGRATIONS_PATH, "_template")

    assert migration.after_forward is None and migration.after_backward is None


def test_migrations_are_ordered_by_name(tmp_path):
    """The migrations are applied in the order of their names, i.e. of the time they were written."""
    for name in ("2026-03-01T000000Z_third", "2026-01-01T000000Z_first", "2026-02-01T120000Z_second", "_draft"):
        write_migration(tmp_path, name)
    (tmp_path / "notes.txt").write_text("Not a migration", encoding="utf-8")

    assert migration_names(tmp_path) == [
        "2026-01-01T000000Z_first",
        "2026-02-01T120000Z_second",
        "2026-03-01T000000Z_third",
    ]


def test_no_migrations(tmp_path):
    """Without migrations, there is no latest one."""
    assert latest_migration(tmp_path) is None


@pytest.mark.parametrize(
    "name",
    [
        "add_gadgets",  # No time
        "2026-01-01_add_gadgets",  # No time of the day
        "2026-01-01T00:00:00Z_add_gadgets",  # Extended time, not a valid module name
        "20260101T000000Z_add_gadgets",  # Basic date
        "2026-13-01T000000Z_add_gadgets",  # The 13th month
        "2026-01-01T000000Z",  # No name
    ],
)
def test_invalid_names_are_refused(name, tmp_path):
    """A module, that is not named after the time it was written in ISO 8601, would be applied out of order."""
    write_migration(tmp_path, name)

    with pytest.raises(MigrationError, match=rf"^The name of the migration {name}\.py does not start with the time"):
        migration_names(tmp_path)


@pytest.mark.parametrize(
    ["body", "function"],
    [
        ["forward = None", "forward"],
        ["def backward(connection):\n    pass", "backward"],
        ["after_forward = 'not a function'", "after_forward"],
        ["def after_backward(connection):\n    pass", "after_backward"],
    ],
)
def test_invalid_modules_are_refused(body, function, tmp_path):
    """A migration must define the migration functions as coroutine functions."""
    write_migration(tmp_path, ADD_GADGETS, body)

    with pytest.raises(MigrationError, match=rf"^The migration {ADD_GADGETS} does not define .* {function}\(\)\.$"):
        load_migrations(tmp_path)


def test_the_optional_functions_are_loaded(tmp_path):
    """The functions, that run after the commit, are optional."""
    write_migration(tmp_path, ADD_GADGETS, "async def after_forward(connection):\n    pass")

    migration = load_migration(tmp_path, ADD_GADGETS)

    assert migration.after_forward is not None and migration.after_backward is None


# ----------------------------------------------------------------------------------------------------------------------
# Migrating a real database
# ----------------------------------------------------------------------------------------------------------------------


def test_migrations_are_applied_in_order(postgres_database, tmp_path, caplog):
    """Each migration is applied and logged, the last one is the current one. The lock is released afterwards."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        with caplog.at_level(logging.INFO):
            await migrate(conn, path=path)

        assert await columns(conn, "gadgets") == ["id", "label"]
        assert await migration_log(conn) == [(ADD_GADGETS, False, "forward"), (ADD_LABEL, True, "forward")]
        assert await current_migration(conn) == ADD_LABEL
        assert not await advisory_locks(conn)

        caplog.clear()
        with caplog.at_level(logging.INFO):
            await migrate(conn, path=path)

        assert len(await migration_log(conn)) == 2  # Nothing was applied again

    run_with_connection(postgres_database, scenario)

    assert [record.getMessage() for record in caplog.records] == ["The sensor data database is up to date."]


def test_migrations_are_logged(postgres_database, tmp_path, caplog):
    """Each migration is logged, when it is applied."""
    path = gadget_migrations(tmp_path)

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_database, lambda conn: migrate(conn, path=path))

    assert [record.getMessage() for record in caplog.records] == [
        f"Migrating the sensor data database forward: {ADD_GADGETS}.",
        f"Migrating the sensor data database forward: {ADD_LABEL}.",
        f"Migrated the sensor data database to {ADD_LABEL}.",
    ]


def test_new_migrations_are_applied(postgres_database, tmp_path):
    """A database, that was migrated before, gets the new migrations only."""
    path = gadget_migrations(tmp_path)
    (path / f"{ADD_LABEL}.py").rename(tmp_path / "later.txt")

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)
        assert await migration_log(conn) == [(ADD_GADGETS, True, "forward")]

        (tmp_path / "later.txt").rename(path / f"{ADD_LABEL}.py")
        await migrate(conn, path=path)

        assert await migration_log(conn) == [(ADD_GADGETS, False, "forward"), (ADD_LABEL, True, "forward")]

    run_with_connection(postgres_database, scenario)


def test_failed_migration_leaves_no_trace(postgres_database, tmp_path):
    """
    A migration, that fails, is rolled back with its log entry. The migrations before it stay applied. The error names
    the migration and the error of the database.
    """
    path = gadget_migrations(tmp_path)
    write_migration(
        path,
        "2026-01-03T000000Z_broken",
        """
        async def forward(connection):
            await connection.execute("CREATE TABLE tools (id integer)")
            await connection.execute("INSERT INTO gadgets (id) VALUES (1), (1)")
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(MigrationError) as error:
            await migrate(conn, path=path)

        assert str(error.value).startswith(
            "Cannot migrate forward 2026-01-03T000000Z_broken: UniqueViolationError: duplicate key value violates"
        )
        assert await migration_log(conn) == [(ADD_GADGETS, False, "forward"), (ADD_LABEL, True, "forward")]
        assert not await columns(conn, "tools")
        assert await conn.fetchval("SELECT count(*) FROM gadgets") == 0
        assert not await advisory_locks(conn)

    run_with_connection(postgres_database, scenario)


def test_failed_first_migration_leaves_an_empty_log(postgres_database, tmp_path):
    """A migration, that raises an error of its own, is rolled back. The log stays empty."""
    write_migration(
        tmp_path,
        ADD_GADGETS,
        """
        from schema_migrations import MigrationError

        async def forward(connection):
            await connection.execute("CREATE TABLE gadgets (id integer)")
            raise MigrationError("The gadgets are not ready.")
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(
            MigrationError, match=rf"^Cannot migrate forward {ADD_GADGETS}: The gadgets are not ready\.$"
        ):
            await migrate(conn, path=tmp_path)

        assert not await migration_log(conn)
        assert not await columns(conn, "gadgets")
        assert await current_migration(conn) is None

    run_with_connection(postgres_database, scenario)


def test_unknown_current_migration_is_refused(postgres_database, tmp_path):
    """A database migrated by a newer version of the logger is not migrated again."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)
        await conn.execute("UPDATE schema_migrations SET name = '2999-01-01T000000Z_future' WHERE is_current")

        for run in (migrate(conn, path=path), migrate_back(conn, target=ADD_GADGETS, path=path)):
            with pytest.raises(MigrationError) as error:
                await run
            assert str(error.value) == (
                "The sensor data database was migrated to 2999-01-01T000000Z_future, which is unknown to this version"
                " of the logger. It was probably migrated by a newer version. Update the logger or migrate the database"
                " back with that version."
            )

        assert len(await migration_log(conn)) == 2
        assert not await advisory_locks(conn)

    run_with_connection(postgres_database, scenario)


def test_migrate_back(postgres_database, tmp_path, caplog):
    """The migrations after the target are undone in the reverse order. Each step is logged."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)

        caplog.clear()
        with caplog.at_level(logging.INFO):
            await migrate_back(conn, target=ADD_GADGETS, path=path)

        assert await columns(conn, "gadgets") == ["id"]
        assert await current_migration(conn) == ADD_GADGETS
        assert [record.getMessage() for record in caplog.records] == [
            f"Migrating the sensor data database backward: {ADD_LABEL}.",
            f"The sensor data database is at {ADD_GADGETS}.",
        ]

        await migrate_back(conn, target=None, path=path)

        assert not await columns(conn, "gadgets")
        assert await current_migration(conn) is None
        assert await migration_log(conn) == [
            (ADD_GADGETS, False, "forward"),
            (ADD_LABEL, False, "forward"),
            (ADD_GADGETS, False, "backward"),
            (None, True, "backward"),
        ]
        assert not await advisory_locks(conn)

        await migrate(conn, path=path)  # And forward again

        assert await columns(conn, "gadgets") == ["id", "label"]
        assert await current_migration(conn) == ADD_LABEL

    run_with_connection(postgres_database, scenario)


def test_migrate_back_to_the_current_migration(postgres_database, tmp_path):
    """Migrating back to the current migration does nothing."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)
        await migrate_back(conn, target=ADD_LABEL, path=path)

        assert len(await migration_log(conn)) == 2

    run_with_connection(postgres_database, scenario)


def test_migrate_back_to_an_unknown_migration(postgres_database, tmp_path):
    """The target of `back` must be a migration of this version. Nothing is changed otherwise."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(MigrationError, match=r"^The migration 2026-01-01_gadgets is unknown to this version"):
            await migrate_back(conn, target="2026-01-01_gadgets", path=path)

        assert not await columns(conn, "schema_migrations")  # Not even the log was created

    run_with_connection(postgres_database, scenario)


@pytest.mark.parametrize(["back_to", "at"], [[None, "the initial schema"], [ADD_GADGETS, ADD_GADGETS]])
def test_migrate_back_to_a_newer_migration(back_to, at, postgres_database, tmp_path):
    """Migrating back to a migration, that is not applied, is refused."""
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=path)
        await migrate_back(conn, target=back_to, path=path)

        with pytest.raises(MigrationError) as error:
            await migrate_back(conn, target=ADD_LABEL, path=path)

        assert str(error.value) == (
            f"The sensor data database is at {at}, which is older than {ADD_LABEL}. Run `python3 migrate.py forward` to"
            " migrate it forward."
        )

    run_with_connection(postgres_database, scenario)


def after_steps_migration(path: Path, failing: str = "") -> None:
    """
    Write a migration, whose steps after the commit record each call in the table `calls`. The step named `failing`
    raises an error after recording the call.
    """
    write_migration(
        path,
        ADD_GADGETS,
        f"""
        async def forward(connection):
            await connection.execute("CREATE TABLE calls (step text)")

        async def backward(connection):
            await connection.execute("INSERT INTO calls VALUES ('backward')")

        async def after_forward(connection):
            await connection.execute("INSERT INTO calls VALUES ('after_forward')")
            if "{failing}" == "after_forward":
                raise RuntimeError("The gadgets are stuck.")

        async def after_backward(connection):
            await connection.execute("INSERT INTO calls VALUES ('after_backward')")
            if "{failing}" == "after_backward":
                raise RuntimeError("The gadgets are stuck.")
        """,
    )


async def calls(conn: asyncpg.Connection) -> list[str]:
    """Return the calls recorded by the migration of `after_steps_migration()`."""
    return [record["step"] for record in await conn.fetch("SELECT step FROM calls")]


def test_after_steps_run_after_the_commit(postgres_database, tmp_path):
    """
    The steps outside of the transaction run after the commit. after_forward() of the current migration runs again on
    each `migrate()`, in case it was interrupted before.
    """
    after_steps_migration(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)
        assert await calls(conn) == ["after_forward"]

        await migrate(conn, path=tmp_path)
        assert await calls(conn) == ["after_forward"] * 2

        await migrate_back(conn, target=None, path=tmp_path)
        assert await calls(conn) == ["after_forward"] * 2 + ["backward", "after_backward"]

    run_with_connection(postgres_database, scenario)


def test_failed_after_forward_is_run_again(postgres_database, tmp_path):
    """
    A migration, whose after_forward() fails, stays applied, because its transaction was committed. after_forward() is
    run again by the next `migrate()`.
    """
    after_steps_migration(tmp_path, failing="after_forward")

    async def scenario(conn: asyncpg.Connection) -> None:
        for _ in range(2):
            with pytest.raises(MigrationError) as error:
                await migrate(conn, path=tmp_path)
            assert str(error.value) == (
                f"The migration {ADD_GADGETS} was applied forward, but its after_forward() failed: RuntimeError: The"
                " gadgets are stuck.. Fix the cause and run `python3 migrate.py forward` again, which runs"
                " after_forward() again."
            )

        assert await current_migration(conn) == ADD_GADGETS
        assert await calls(conn) == ["after_forward"] * 2
        assert not await advisory_locks(conn)

    run_with_connection(postgres_database, scenario)


def test_failed_after_backward(postgres_database, tmp_path):
    """A migration, whose after_backward() fails, stays undone, because its transaction was committed."""
    after_steps_migration(tmp_path, failing="after_backward")

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)

        with pytest.raises(MigrationError) as error:
            await migrate_back(conn, target=None, path=tmp_path)

        assert str(error.value) == (
            f"The migration {ADD_GADGETS} was applied backward, but its after_backward() failed: RuntimeError: The"
            " gadgets are stuck.. Fix the cause and finish the steps of after_backward() by hand."
        )
        assert await current_migration(conn) is None

    run_with_connection(postgres_database, scenario)


def test_lost_connection_while_migrating(postgres_database, tmp_path):
    """
    A migration, whose connection is lost, is not applied. The lock is not released by the runner, but by the database
    with the session.
    """
    write_migration(
        tmp_path,
        ADD_GADGETS,
        """
        async def forward(connection):
            await connection.execute("CREATE TABLE gadgets (id integer)")
            await connection.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(MigrationError, match=rf"^Cannot migrate forward {ADD_GADGETS}: \w+Error"):
            await migrate(conn, path=tmp_path)

        assert conn.is_closed()

    run_with_connection(postgres_database, scenario)

    async def check(conn: asyncpg.Connection) -> None:
        assert not await columns(conn, "gadgets")
        assert not await migration_log(conn)
        assert not await advisory_locks(conn)

    run_with_connection(postgres_database, check)


def test_concurrent_runs_apply_each_migration_once(postgres_database, tmp_path, caplog):
    """
    Two instances of migrate.py started at the same time do not apply the migrations twice: the second one waits for
    the lock and then finds the database up to date.
    """
    write_migration(
        tmp_path,
        ADD_GADGETS,
        """
        async def forward(connection):
            await connection.execute("SELECT pg_sleep(0.5)")
            await connection.execute("CREATE TABLE gadgets (id integer)")
        """,
    )

    async def scenario() -> None:
        first, second = [await asyncpg.connect(postgres_database, timeout=POSTGRES_TIMEOUT) for _ in range(2)]
        try:
            with caplog.at_level(logging.INFO):
                await asyncio.gather(migrate(first, path=tmp_path), migrate(second, path=tmp_path))
            assert await migration_log(first) == [(ADD_GADGETS, True, "forward")]
        finally:
            await first.close()
            await second.close()

    asyncio.run(scenario())

    messages = [record.getMessage() for record in caplog.records]
    assert messages.count(f"Migrating the sensor data database forward: {ADD_GADGETS}.") == 1
    assert (
        messages.count("Waiting for another instance of migrate.py to finish migrating the sensor data database.") == 1
    )
    assert messages.count("The sensor data database is up to date.") == 1


def test_migration_waits_for_the_lock(postgres_database, tmp_path):
    """A migration does not start, while another session holds the lock, and starts as soon as it is released."""
    path = gadget_migrations(tmp_path)

    async def scenario() -> None:
        holder, migrator = [await asyncpg.connect(postgres_database, timeout=POSTGRES_TIMEOUT) for _ in range(2)]
        try:
            await holder.execute("SELECT pg_advisory_lock($1)", LOCK_KEY)
            migration = asyncio.create_task(migrate(migrator, path=path))
            while (False,) not in await advisory_locks(holder):  # Until the migration waits for the lock
                await asyncio.sleep(0.01)
            assert not await columns(holder, "gadgets")

            await holder.execute("SELECT pg_advisory_unlock($1)", LOCK_KEY)
            await asyncio.wait_for(migration, POSTGRES_TIMEOUT)

            assert await current_migration(holder) == ADD_LABEL
        finally:
            await holder.close()
            await migrator.close()

    asyncio.run(scenario())


def test_log_is_readable_by_everybody(postgres_database, tmp_path):
    """The migration log only holds names, so every login may read it, e.g. the minimal login of the logger."""
    gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)
        assert await conn.fetchval("SELECT has_table_privilege('public', 'schema_migrations', 'SELECT')")

    run_with_connection(postgres_database, scenario)


def test_only_one_migration_is_current(postgres_database, tmp_path):
    """The log cannot have two current migrations."""
    gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)
        with pytest.raises(asyncpg.exceptions.UniqueViolationError):
            await conn.execute("UPDATE schema_migrations SET is_current = true")

    run_with_connection(postgres_database, scenario)


# ----------------------------------------------------------------------------------------------------------------------
# The check of the schema by the logger
# ----------------------------------------------------------------------------------------------------------------------


def test_check_schema(postgres_database, tmp_path):
    """
    The logger accepts a database at the last migration only: not a database, that was never migrated, migrated back,
    migrated to an older schema or by a newer version.
    """
    path = gadget_migrations(tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(SchemaVersionError, match=r"^The database was not migrated yet"):
            await check_schema(conn, path)

        await migrate(conn, path=path)
        await check_schema(conn, path)

        await migrate_back(conn, target=ADD_GADGETS, path=path)
        with pytest.raises(SchemaVersionError, match=rf"^The database is at the schema {ADD_GADGETS}, but"):
            await check_schema(conn, path)

        await migrate_back(conn, target=None, path=path)
        with pytest.raises(SchemaVersionError, match=r"^The database was not migrated yet"):
            await check_schema(conn, path)

        await migrate(conn, path=path)
        (path / f"{ADD_LABEL}.py").rename(path / "removed.txt")  # Like an older version of the logger
        with pytest.raises(SchemaVersionError, match=rf"^The database was migrated to the schema {ADD_LABEL}, which"):
            await check_schema(conn, path)

    run_with_connection(postgres_database, scenario)


# ----------------------------------------------------------------------------------------------------------------------
# Migrations, that the runner must be able to host, e.g. continuous aggregates of TimescaleDB
# ----------------------------------------------------------------------------------------------------------------------

CONTINUOUS_AGGREGATE = "2027-01-01T000000Z_add_daily_means"


def continuous_aggregate_migration(path: Path, refresh_in_transaction: bool = False) -> None:
    """
    Write a migration, that creates a continuous aggregate of sensor_data. The aggregate is created without data in the
    transaction and refreshed after the commit, because TimescaleDB refuses to refresh it in a transaction.
    """
    write_migration(
        path,
        CONTINUOUS_AGGREGATE,
        f"""
        async def forward(connection):
            await connection.execute(
                "CREATE MATERIALIZED VIEW sensor_data_1d WITH (timescaledb.continuous) AS"
                " SELECT time_bucket('1 day', time) AS bucket, sensor_id, avg(value) AS mean FROM sensor_data"
                " GROUP BY 1, 2 WITH NO DATA"
            )
            await connection.execute(
                "SELECT add_continuous_aggregate_policy('sensor_data_1d', start_offset => INTERVAL '3 days',"
                " end_offset => INTERVAL '1 day', schedule_interval => INTERVAL '1 day')"
            )
            if {refresh_in_transaction}:
                await after_forward(connection)

        async def backward(connection):
            await connection.execute("DROP MATERIALIZED VIEW sensor_data_1d")

        async def after_forward(connection):
            await connection.execute("CALL refresh_continuous_aggregate('sensor_data_1d', NULL, NULL)")
        """,
    )


def test_continuous_aggregate_in_after_forward(postgres_database, tmp_path):
    """
    A continuous aggregate is created without data in the transaction of the migration, and refreshed after the commit.
    Migrating back drops it in a transaction.
    """
    shutil.copy(MIGRATIONS_PATH / f"{BASELINE}.py", tmp_path)

    async def scenario(conn: asyncpg.Connection) -> None:
        await migrate(conn, path=tmp_path)
        sensor_id = await conn.fetchval("INSERT INTO sensors (label) VALUES ('Lab 1 temperature') RETURNING id")
        await conn.execute(
            "INSERT INTO sensor_data (time, sensor_id, value) VALUES"
            " ('2026-01-01 00:00:00+00', $1, 1), ('2026-01-01 12:00:00+00', $1, 3), ('2026-01-02 00:00:00+00', $1, 5)",
            sensor_id,
        )
        continuous_aggregate_migration(tmp_path)

        await migrate(conn, path=tmp_path)

        means = await conn.fetch("SELECT mean FROM sensor_data_1d ORDER BY bucket")
        assert [record["mean"] for record in means] == [2.0, 5.0]
        jobs = await conn.fetch(
            "SELECT schedule_interval FROM timescaledb_information.jobs WHERE proc_name = $1",
            "policy_refresh_continuous_aggregate",
        )
        assert [record["schedule_interval"] for record in jobs] == [timedelta(days=1)]

        await migrate_back(conn, target=BASELINE, path=tmp_path)

        assert await conn.fetchval("SELECT to_regclass('sensor_data_1d')") is None
        assert await current_migration(conn) == BASELINE

    run_with_connection(postgres_database, scenario)


def test_continuous_aggregate_cannot_be_refreshed_in_the_transaction(postgres_database, tmp_path):
    """TimescaleDB refuses to refresh a continuous aggregate in a transaction, so the migration is rolled back."""
    shutil.copy(MIGRATIONS_PATH / f"{BASELINE}.py", tmp_path)
    continuous_aggregate_migration(tmp_path, refresh_in_transaction=True)

    async def scenario(conn: asyncpg.Connection) -> None:
        with pytest.raises(MigrationError, match=r"cannot run inside a transaction block"):
            await migrate(conn, path=tmp_path)

        assert await current_migration(conn) == BASELINE
        assert await conn.fetchval("SELECT to_regclass('sensor_data_1d')") is None

    run_with_connection(postgres_database, scenario)
