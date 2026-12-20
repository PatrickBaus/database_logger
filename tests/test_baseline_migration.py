"""
Tests of the baseline migration against a real PostgreSQL: it creates the schema of the production database on an empty
database and adopts a database, that was created by hand before the migrations (tests/schema_before_migrations.sql),
unchanged. These tests are skipped without a database, see "Tests" in the README.
"""

import logging
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from database_logger import POSTGRES_STMS
from schema_migrations import MigrationError, current_migration, migrate, migrate_back
from tests.conftest import LEGACY_SCHEMA_FILE
from tests.helpers import run_sql, run_with_connection, temporary_database

BASELINE = "2026-12-20T233636Z_baseline"
SENSOR_UUID = UUID("5f0c3b1e-4d2a-4c8e-9a7b-1e2d3c4b5a69")
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
LEGACY_SCHEMA = LEGACY_SCHEMA_FILE.read_text(encoding="utf-8")
# The schema of a hand-made database on a plain PostgreSQL without TimescaleDB
LEGACY_PLAIN_SCHEMA = LEGACY_SCHEMA[: LEGACY_SCHEMA.index("SELECT create_hypertable")]

# A description of the schema like `pg_dump --schema-only` gives it, from the catalog. The migration log is left out.
SCHEMA_QUERIES = {
    "columns": """
        SELECT table_name, column_name, ordinal_position, data_type, is_nullable, column_default
        FROM information_schema.columns
        WHERE table_schema = current_schema() AND table_name <> 'schema_migrations'
        ORDER BY 1, 3
    """,
    "constraints": """
        SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid) FROM pg_constraint
        WHERE connamespace = current_schema()::regnamespace AND conrelid::regclass::text <> 'schema_migrations'
        ORDER BY 1, 2
    """,
    "indexes": """
        SELECT tablename, indexname, indexdef FROM pg_indexes
        WHERE schemaname = current_schema() AND tablename <> 'schema_migrations'
        ORDER BY 1, 2
    """,
    "sequences": """
        SELECT sequencename, data_type::text, start_value, min_value, max_value, increment_by, cycle, cache_size,
            pg_get_serial_sequence('sensors', 'id')
        FROM pg_sequences WHERE schemaname = current_schema() AND sequencename NOT LIKE 'schema_migrations%'
        ORDER BY 1
    """,
    "triggers": """
        SELECT tgrelid::regclass::text, tgname FROM pg_trigger
        WHERE NOT tgisinternal AND tgrelid::regclass::text IN ('sensors', 'sensor_data')
        ORDER BY 1, 2
    """,
}
HYPERTABLE_QUERY = """
    SELECT hypertable_name, column_name, dimension_type, time_interval FROM timescaledb_information.dimensions
    ORDER BY dimension_number
"""


async def describe_schema(conn: asyncpg.Connection) -> dict[str, list[tuple]]:
    """Describe the schema of the database by its catalog, including the hypertables, if TimescaleDB is installed."""
    schema = {name: [tuple(record) for record in await conn.fetch(query)] for name, query in SCHEMA_QUERIES.items()}
    if await conn.fetchval("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')"):
        schema["hypertables"] = [tuple(record) for record in await conn.fetch(HYPERTABLE_QUERY)]
    return schema


async def add_data(conn: asyncpg.Connection) -> int:
    """Add a sensor and a row of data, and return the id of the sensor."""
    sensor_id = await conn.fetchval(
        "INSERT INTO sensors (label, uuid) VALUES ('Lab 1 temperature', $1) RETURNING id", SENSOR_UUID
    )
    await conn.execute("INSERT INTO sensor_data (time, sensor_id, value) VALUES ($1, $2, 21.5)", START, sensor_id)
    return sensor_id


async def stored_data(conn: asyncpg.Connection) -> list[tuple[Any, ...]]:
    """Return the sensors and their data."""
    records = await conn.fetch(
        "SELECT sensors.id, label, uuid, time, value FROM sensors JOIN sensor_data ON sensor_id = sensors.id"
    )
    return [tuple(record) for record in records]


@pytest.fixture(name="other_database")
def other_database_fixture(postgres_uri: str) -> Iterator[str]:
    """A second empty database with the TimescaleDB extension, besides `postgres_database`."""
    with temporary_database(postgres_uri, timescaledb=True) as uri:
        yield uri


def test_baseline_creates_the_production_schema(postgres_database, other_database):
    """
    The baseline creates the same schema on an empty database as the production database has, which was created by
    hand: sensor_data is a hypertable partitioned by time into chunks of 30 days.
    """
    run_with_connection(postgres_database, migrate)
    migrated = run_with_connection(postgres_database, describe_schema)
    run_sql(other_database, LEGACY_SCHEMA)
    legacy = run_with_connection(other_database, describe_schema)

    assert migrated == legacy
    assert migrated["hypertables"] == [("sensor_data", "time", "Time", timedelta(days=30))]
    assert [index[1] for index in migrated["indexes"]] == [
        "idx_sensorid_time",
        "sensor_data_time_idx",
        "idx_sensor_uuid",
        "sensors_pkey",
    ]
    assert run_with_connection(postgres_database, current_migration) == BASELINE


def test_baseline_adopts_the_production_database(postgres_legacy_schema, caplog):
    """A database created by hand before the migrations is adopted unchanged, with its data."""

    async def scenario(conn: asyncpg.Connection) -> None:
        sensor_id = await add_data(conn)
        before = await describe_schema(conn)

        with caplog.at_level(logging.INFO):
            await migrate(conn)

        assert await describe_schema(conn) == before
        assert await stored_data(conn) == [(sensor_id, "Lab 1 temperature", SENSOR_UUID, START, 21.5)]
        assert await current_migration(conn) == BASELINE

    run_with_connection(postgres_legacy_schema, scenario)

    assert "Adopted the existing tables sensors and sensor_data unchanged." in caplog.text


def test_baseline_refuses_a_different_schema(postgres_legacy_schema):
    """
    An existing database, that differs from the schema, is not adopted. The error lists the differences, nothing is
    changed.
    """
    run_sql(
        postgres_legacy_schema,
        """
        ALTER TABLE sensors ALTER COLUMN uuid TYPE text;
        ALTER TABLE sensors ALTER COLUMN uuid SET NOT NULL;
        ALTER TABLE sensors ALTER COLUMN label DROP NOT NULL;
        ALTER TABLE sensors ALTER COLUMN enabled SET DEFAULT false;
        ALTER TABLE sensors ALTER COLUMN sensor_sid DROP DEFAULT;
        ALTER TABLE sensors ADD COLUMN location text;
        DROP INDEX idx_sensor_uuid;
        CREATE INDEX idx_sensor_uuid ON sensors (uuid, sensor_sid);
        ALTER TABLE sensor_data DROP CONSTRAINT sensor_data_sensor_id_fkey;
        ALTER TABLE sensors DROP CONSTRAINT sensors_pkey;
        ALTER TABLE sensors ADD CONSTRAINT sensors_pkey PRIMARY KEY (id, sensor_sid);
        DROP INDEX idx_sensorid_time;
        ALTER TABLE sensor_data DROP COLUMN value;
        """,
    )

    async def scenario(conn: asyncpg.Connection) -> None:
        before = await describe_schema(conn)

        with pytest.raises(MigrationError) as error:
            await migrate(conn)

        assert str(error.value) == (
            f"Cannot migrate forward {BASELINE}: The existing tables sensors and sensor_data differ from the schema of"
            " the logger. Fix them by hand, nothing was changed:\n"
            "  - The column sensors.label is nullable instead of NOT NULL.\n"
            "  - The column sensors.enabled has the default false instead of true.\n"
            "  - The column sensors.sensor_sid has the default none instead of 0.\n"
            "  - The column sensors.uuid is of the type text instead of uuid.\n"
            "  - The column sensors.uuid is NOT NULL instead of nullable.\n"
            "  - The column sensors.location is unexpected.\n"
            "  - The constraint sensors_pkey of sensors is PRIMARY KEY (id, sensor_sid) instead of PRIMARY KEY (id).\n"
            "  - The index idx_sensor_uuid of sensors is not UNIQUE btree (uuid, sensor_sid) WHERE (enabled IS TRUE).\n"
            "  - The column sensor_data.value is missing.\n"
            "  - The constraint sensor_data_sensor_id_fkey (FOREIGN KEY (sensor_id) REFERENCES sensors(id)) of"
            " sensor_data is missing.\n"
            "  - The index idx_sensorid_time of sensor_data is missing, expected UNIQUE btree (sensor_id, time)."
        )
        assert await describe_schema(conn) == before
        assert await current_migration(conn) is None

    run_with_connection(postgres_legacy_schema, scenario)


@pytest.mark.parametrize(
    ["schema", "difference"],
    [
        [
            LEGACY_PLAIN_SCHEMA,
            "The table sensor_data is not a hypertable, but the timescaledb extension is installed. Convert it with"
            " create_hypertable('sensor_data', 'time', chunk_time_interval => INTERVAL '30 days', migrate_data =>"
            " true) or uninstall the extension.",
        ],
        [
            LEGACY_SCHEMA + "SELECT add_dimension('sensor_data', by_hash('sensor_id', 2));",
            "The hypertable sensor_data is partitioned by time, sensor_id instead of time only.",
        ],
    ],
)
def test_baseline_refuses_a_different_hypertable(schema, difference, postgres_database):
    """With TimescaleDB, sensor_data must be a hypertable partitioned by time only."""
    run_sql(postgres_database, schema)

    with pytest.raises(MigrationError) as error:
        run_with_connection(postgres_database, migrate)

    assert str(error.value).endswith(f"nothing was changed:\n  - {difference}")


def test_baseline_refuses_a_partial_schema(postgres_database):
    """A database, that has only some of the tables, is not changed."""
    run_sql(postgres_database, "CREATE TABLE sensors (id integer)")

    with pytest.raises(MigrationError) as error:
        run_with_connection(postgres_database, migrate)

    assert str(error.value) == (
        f"Cannot migrate forward {BASELINE}: The database has the table sensors, but not the others of the logger."
        " Create them by hand or drop it, nothing was changed."
    )
    assert (
        run_with_connection(postgres_database, lambda conn: conn.fetchval("SELECT to_regclass('sensor_data')")) is None
    )


def test_baseline_without_timescaledb(postgres_plain_database, caplog):
    """On a plain PostgreSQL without TimescaleDB, sensor_data is a plain table, and the logger can write to it."""

    async def scenario(conn: asyncpg.Connection) -> None:
        with caplog.at_level(logging.WARNING):
            await migrate(conn)
        sensor_id = await add_data(conn)

        skipped = await conn.fetch(
            POSTGRES_STMS["insert_data"], [START + timedelta(seconds=1)], [SENSOR_UUID], [0], [22]
        )

        assert not skipped
        assert len(await conn.fetch("SELECT * FROM sensor_data WHERE sensor_id = $1", sensor_id)) == 2
        assert "hypertables" not in await describe_schema(conn)

    run_with_connection(postgres_plain_database, scenario)

    assert [record.getMessage() for record in caplog.records] == [
        "The timescaledb extension is not installed, so sensor_data is a plain table. Install the extension before the"
        " first migration to get a hypertable."
    ]


def test_baseline_adopts_a_plain_postgres_database(postgres_plain_database, postgres_uri):
    """
    A database created by hand on a plain PostgreSQL is adopted unchanged, and has the same schema as one created by
    the baseline.
    """
    run_sql(postgres_plain_database, LEGACY_PLAIN_SCHEMA)
    legacy = run_with_connection(postgres_plain_database, describe_schema)

    run_with_connection(postgres_plain_database, migrate)

    assert run_with_connection(postgres_plain_database, describe_schema) == legacy
    assert run_with_connection(postgres_plain_database, current_migration) == BASELINE
    with temporary_database(postgres_uri, timescaledb=False) as empty_database:
        run_with_connection(empty_database, migrate)
        assert run_with_connection(empty_database, describe_schema) == legacy


def test_baseline_backward_keeps_the_tables(postgres_schema, caplog):
    """
    Migrating back keeps the tables and the data, only the schema version is set back. Migrating forward again adopts
    the tables.
    """

    async def scenario(conn: asyncpg.Connection) -> None:
        await add_data(conn)
        before = await describe_schema(conn)
        data = await stored_data(conn)

        await migrate_back(conn, target=None)

        assert await current_migration(conn) is None
        assert await describe_schema(conn) == before
        assert await stored_data(conn) == data

        await migrate(conn)

        assert await current_migration(conn) == BASELINE
        assert await stored_data(conn) == data

    with caplog.at_level(logging.INFO):
        run_with_connection(postgres_schema, scenario)

    assert "Kept the tables sensors and sensor_data, they hold the data." in caplog.text
    assert "Adopted the existing tables sensors and sensor_data unchanged." in caplog.text
