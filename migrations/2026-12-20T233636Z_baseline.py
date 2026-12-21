"""
The schema of the sensor data database before the migrations: the tables `sensors` and `sensor_data`.

On an empty database, the tables are created. `sensor_data` becomes a hypertable partitioned by `time` into chunks of
30 days, if the timescaledb extension is installed. The migration does not install the extension, because that needs a
superuser. A plain PostgreSQL gets a plain table.

The databases created before the migrations already have these tables. They are adopted unchanged, if their columns,
the primary key, the foreign key and the unique indexes match the schema below. Otherwise, the migration fails and lists
the differences, so that they can be fixed by hand. Nothing is added to or dropped from an existing database.

Migrating back keeps the tables, because they hold the data and predate the migrations. It only sets the schema version
back to the initial schema.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import logging

import asyncpg

from schema_migrations import MigrationError

# Shipped disabled: it is tested with a dry run at each start, before it is enabled.
ENABLED = False

CREATE_TABLES = """
    CREATE TABLE sensors (
        id serial CONSTRAINT sensors_pkey PRIMARY KEY,
        label text NOT NULL,
        enabled boolean DEFAULT true NOT NULL,
        sensor_sid integer DEFAULT 0 NOT NULL,
        uuid uuid
    );
    CREATE UNIQUE INDEX idx_sensor_uuid ON sensors (uuid, sensor_sid) WHERE (enabled IS TRUE);
    CREATE TABLE sensor_data (
        "time" timestamp with time zone DEFAULT now() NOT NULL,
        sensor_id integer NOT NULL CONSTRAINT sensor_data_sensor_id_fkey REFERENCES sensors (id),
        value double precision NOT NULL
    );
    CREATE UNIQUE INDEX idx_sensorid_time ON sensor_data (sensor_id, "time");
"""
# This also creates the index sensor_data_time_idx on ("time" DESC)
CREATE_HYPERTABLE = "SELECT create_hypertable('sensor_data', 'time', chunk_time_interval => INTERVAL '30 days')"

# The columns of each table in their order: name, type, NOT NULL and default
EXPECTED_COLUMNS: dict[str, list[tuple[str, str, bool, str | None]]] = {
    "sensors": [
        ("id", "integer", True, "nextval('sensors_id_seq'::regclass)"),
        ("label", "text", True, None),
        ("enabled", "boolean", True, "true"),
        ("sensor_sid", "integer", True, "0"),
        ("uuid", "uuid", False, None),
    ],
    "sensor_data": [
        ("time", "timestamp with time zone", True, "now()"),
        ("sensor_id", "integer", True, None),
        ("value", "double precision", True, None),
    ],
}
# The primary and foreign keys of each table by name, as pg_get_constraintdef() shows them
EXPECTED_CONSTRAINTS: dict[str, dict[str, str]] = {
    "sensors": {"sensors_pkey": "PRIMARY KEY (id)"},
    "sensor_data": {"sensor_data_sensor_id_fkey": "FOREIGN KEY (sensor_id) REFERENCES sensors(id)"},
}
# The unique indexes of each table by name: the columns and the condition of a partial index
EXPECTED_UNIQUE_INDEXES: dict[str, dict[str, tuple[list[str], str | None]]] = {
    "sensors": {"idx_sensor_uuid": (["uuid", "sensor_sid"], "(enabled IS TRUE)")},
    "sensor_data": {"idx_sensorid_time": (["sensor_id", "time"], None)},
}

COLUMNS_QUERY = """
    SELECT attname AS name, format_type(atttypid, atttypmod) AS type, attnotnull AS not_null,
        pg_get_expr(adbin, adrelid) AS default
    FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped
    ORDER BY attnum
"""
CONSTRAINTS_QUERY = """
    SELECT conname AS name, pg_get_constraintdef(oid) AS definition
    FROM pg_constraint WHERE conrelid = $1::regclass
"""
INDEXES_QUERY = """
    SELECT class.relname AS name, pg_index.indisunique AS is_unique, pg_am.amname AS method,
        ARRAY(
            SELECT attname FROM unnest(pg_index.indkey::smallint[]) WITH ORDINALITY AS key(attnum, position)
            JOIN pg_attribute ON attrelid = pg_index.indrelid AND pg_attribute.attnum = key.attnum
            ORDER BY position
        ) AS columns,
        pg_index.indnkeyatts = cardinality(pg_index.indkey::smallint[]) AS has_only_key_columns,
        pg_get_expr(pg_index.indpred, pg_index.indrelid) AS predicate
    FROM pg_index JOIN pg_class AS class ON class.oid = pg_index.indexrelid JOIN pg_am ON pg_am.oid = class.relam
    WHERE pg_index.indrelid = $1::regclass
"""
DIMENSIONS_QUERY = """
    SELECT column_name FROM timescaledb_information.dimensions
    WHERE hypertable_schema = current_schema() AND hypertable_name = 'sensor_data'
    ORDER BY dimension_number
"""


async def _has_timescaledb(connection: asyncpg.Connection) -> bool:
    """Return whether the timescaledb extension is installed in the database."""
    return await connection.fetchval("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')")


async def _column_differences(connection: asyncpg.Connection, table: str) -> list[str]:
    """Return the differences of the columns of the table from the expected ones."""
    differences = []
    columns = {record["name"]: record for record in await connection.fetch(COLUMNS_QUERY, table)}
    for name, column_type, not_null, default in EXPECTED_COLUMNS[table]:
        column = columns.pop(name, None)
        if column is None:
            differences.append(f"The column {table}.{name} is missing.")
            continue
        if column["type"] != column_type:
            differences.append(f"The column {table}.{name} is of the type {column['type']} instead of {column_type}.")
        if column["not_null"] != not_null:
            found, expected = ("NOT NULL", "nullable") if column["not_null"] else ("nullable", "NOT NULL")
            differences.append(f"The column {table}.{name} is {found} instead of {expected}.")
        if column["default"] != default:
            differences.append(
                f"The column {table}.{name} has the default {column['default'] or 'none'} instead of"
                f" {default or 'none'}."
            )
    differences.extend(f"The column {table}.{name} is unexpected." for name in columns)
    return differences


async def _constraint_differences(connection: asyncpg.Connection, table: str) -> list[str]:
    """Return the differences of the primary and foreign keys of the table from the expected ones."""
    differences = []
    constraints = {record["name"]: record["definition"] for record in await connection.fetch(CONSTRAINTS_QUERY, table)}
    for name, definition in EXPECTED_CONSTRAINTS[table].items():
        if name not in constraints:
            differences.append(f"The constraint {name} ({definition}) of {table} is missing.")
        elif constraints[name] != definition:
            differences.append(f"The constraint {name} of {table} is {constraints[name]} instead of {definition}.")
    return differences


async def _index_differences(connection: asyncpg.Connection, table: str) -> list[str]:
    """Return the differences of the unique indexes of the table from the expected ones."""
    differences = []
    indexes = {record["name"]: record for record in await connection.fetch(INDEXES_QUERY, table)}
    for name, (columns, predicate) in EXPECTED_UNIQUE_INDEXES[table].items():
        expected = f"UNIQUE btree ({', '.join(columns)}){'' if predicate is None else f' WHERE {predicate}'}"
        index = indexes.get(name)
        if index is None:
            differences.append(f"The index {name} of {table} is missing, expected {expected}.")
            continue
        found = (
            index["is_unique"],
            index["method"],
            index["columns"],
            index["has_only_key_columns"],
            index["predicate"],
        )
        if found != (True, "btree", columns, True, predicate):
            differences.append(f"The index {name} of {table} is not {expected}.")
    return differences


async def _hypertable_differences(connection: asyncpg.Connection) -> list[str]:
    """Return the differences of sensor_data from a hypertable partitioned by time only, if TimescaleDB is installed."""
    if not await _has_timescaledb(connection):
        return []
    dimensions = [record["column_name"] for record in await connection.fetch(DIMENSIONS_QUERY)]
    if not dimensions:
        return [
            "The table sensor_data is not a hypertable, but the timescaledb extension is installed. Convert it with"
            " create_hypertable('sensor_data', 'time', chunk_time_interval => INTERVAL '30 days', migrate_data =>"
            " true) or uninstall the extension."
        ]
    if dimensions != ["time"]:
        return [f"The hypertable sensor_data is partitioned by {', '.join(dimensions)} instead of time only."]
    return []


async def _adopt(connection: asyncpg.Connection) -> None:
    """Check, that the existing tables match the schema, and raise an error listing the differences otherwise."""
    differences = []
    for table in EXPECTED_COLUMNS:
        differences += await _column_differences(connection, table)
        differences += await _constraint_differences(connection, table)
        differences += await _index_differences(connection, table)
    differences += await _hypertable_differences(connection)
    if differences:
        raise MigrationError(
            "The existing tables sensors and sensor_data differ from the schema of the logger. Fix them by hand,"
            " nothing was changed:\n" + "\n".join(f"  - {difference}" for difference in differences)
        )
    logging.getLogger(__name__).info("Adopted the existing tables sensors and sensor_data unchanged.")


async def forward(connection: asyncpg.Connection) -> None:
    """Create the tables on an empty database, or adopt the existing ones unchanged, if they match."""
    existing = [
        table for table in EXPECTED_COLUMNS if await connection.fetchval("SELECT to_regclass($1)", table) is not None
    ]
    if len(existing) == len(EXPECTED_COLUMNS):
        await _adopt(connection)
        return
    if existing:
        raise MigrationError(
            f"The database has the table {existing[0]}, but not the others of the logger. Create them by hand or"
            " drop it, nothing was changed."
        )
    await connection.execute(CREATE_TABLES)
    if await _has_timescaledb(connection):
        await connection.execute(CREATE_HYPERTABLE)
    else:
        logging.getLogger(__name__).warning(
            "The timescaledb extension is not installed, so sensor_data is a plain table. Install the extension"
            " before the first migration to get a hypertable."
        )


async def backward(connection: asyncpg.Connection) -> None:  # pylint: disable=unused-argument
    """Keep the tables, they hold the data. The runner sets the schema version back to the initial schema."""
    logging.getLogger(__name__).info("Kept the tables sensors and sensor_data, they hold the data.")
