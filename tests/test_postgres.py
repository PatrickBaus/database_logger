"""
Tests of the SQL statements of the logger against a real PostgreSQL with TimescaleDB and the schema of the production
database, created by the migrations. The fake connection of tests/test_consumer.py only mimics them. These tests are
skipped without a database, see "Tests" in the README.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import asyncpg

import schema_migrations
from database_logger import MAX_BATCH_SIZE, POSTGRES_STMS, DatabaseLogger, DatabaseRow
from schema_migrations import migrate
from tests.helpers import ADD_GADGETS, run_sql, run_until, write_migration
from typedefs import DatabaseParams

START = datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc)


def run(database: str, scenario: Callable[[asyncpg.Connection], Awaitable[None]]) -> None:
    """Run the scenario with a connection to the database."""

    async def connect_and_run() -> None:
        conn = await asyncpg.connect(database)
        try:
            await scenario(conn)
        finally:
            await conn.close()

    asyncio.run(connect_and_run())


async def add_sensor(conn: asyncpg.Connection, label: str, uuid: UUID, sid: int = 0, enabled: bool = True) -> int:
    """Add a sensor to the table `sensors` and return its id."""
    return await conn.fetchval(
        "INSERT INTO sensors (label, uuid, sensor_sid, enabled) VALUES ($1, $2, $3, $4) RETURNING id",
        label,
        uuid,
        sid,
        enabled,
    )


async def stored_rows(conn: asyncpg.Connection) -> list[tuple[datetime, int, float]]:
    """Return the rows of the table `sensor_data`."""
    return [
        tuple(record) for record in await conn.fetch("SELECT time, sensor_id, value FROM sensor_data ORDER BY 2, 1")
    ]


def create_event(uuid: UUID, index: int, **kwargs):
    """Create a valid Kraken data event, `index` seconds after `START`."""
    return {"timestamp": Decimal(START.timestamp()) + index, "uuid": str(uuid), "sid": 0, "value": index} | kwargs


def test_schema_is_hypertable(postgres_schema):
    """
    Test that the schema is the one of the production database: sensor_data is a hypertable partitioned by time. The
    length of its chunks is up to the migrations.
    """

    async def scenario(conn: asyncpg.Connection) -> None:
        # The rollups, that the migrations add, are hypertables as well
        dimensions = await conn.fetch(
            "SELECT column_name FROM timescaledb_information.dimensions WHERE hypertable_name = 'sensor_data'"
        )
        assert [record["column_name"] for record in dimensions] == ["time"]
        indexes = await conn.fetch("SELECT indexname FROM pg_indexes WHERE tablename = 'sensor_data' ORDER BY 1")
        assert [record["indexname"] for record in indexes] == ["idx_sensorid_time", "sensor_data_time_idx"]

    run(postgres_schema, scenario)


def test_insert_data_reports_skipped_rows(postgres_schema):
    """
    Test that the statement inserts the rows of known and enabled sensors and reports the (1-based) positions of the
    rows of unknown or disabled sensors and of duplicates within the batch and of rows already stored.
    """
    temperature, humidity, disabled, unknown = uuid4(), uuid4(), uuid4(), uuid4()

    async def scenario(conn: asyncpg.Connection) -> None:
        temperature_id = await add_sensor(conn, "Lab 1 temperature", temperature)
        humidity_id = await add_sensor(conn, "Lab 1 humidity", humidity, sid=1)
        await add_sensor(conn, "Lab 2 temperature", disabled, enabled=False)
        rows = [
            (START, temperature, 0, 20),
            (START, humidity, 1, 45),
            (START, humidity, 0, 46),  # Unknown sid
            (START, disabled, 0, 21),
            (START, unknown, 0, 22),
            (START, temperature, 0, 20),  # Duplicate in the batch
            (START + timedelta(seconds=1), temperature, 0, Decimal("20.5")),
        ]

        skipped = await conn.fetch(POSTGRES_STMS["insert_data"], *zip(*rows))

        assert [tuple(record) for record in skipped] == [(3, True), (4, True), (5, True), (6, False)]
        assert await stored_rows(conn) == [
            (START, temperature_id, 20.0),
            (START + timedelta(seconds=1), temperature_id, 20.5),
            (START, humidity_id, 45.0),
        ]

        # Rows, that are already stored, are duplicates as well
        skipped = await conn.fetch(POSTGRES_STMS["insert_data"], *zip(*rows[:2]))

        assert [tuple(record) for record in skipped] == [(1, False), (2, False)]
        assert len(await stored_rows(conn)) == 3

    run(postgres_schema, scenario)


def test_insert_data_stores_the_first_duplicate(postgres_schema):
    """
    Test that the first of the rows of the same sensor and time in a batch is stored, because the statement reports
    the later ones as duplicates.
    """
    uuid = uuid4()

    async def scenario(conn: asyncpg.Connection) -> None:
        sensor_id = await add_sensor(conn, "Lab 1 temperature", uuid)
        rows = [(START, uuid, 0, 20), (START, uuid, 0, 21)]

        skipped = await conn.fetch(POSTGRES_STMS["insert_data"], *zip(*rows))

        assert [tuple(record) for record in skipped] == [(2, False)]
        assert await stored_rows(conn) == [(START, sensor_id, 20.0)]

    run(postgres_schema, scenario)


def test_insert_data_uses_the_enabled_sensor(postgres_schema):
    """
    Test that the rows are stored for the enabled sensor, if a disabled sensor has the same uuid and sid. The unique
    index of the sensors only covers the enabled ones, so a sensor can be replaced by disabling the old row.
    """
    uuid = uuid4()

    async def scenario(conn: asyncpg.Connection) -> None:
        await add_sensor(conn, "Lab 1 temperature (old)", uuid, enabled=False)
        sensor_id = await add_sensor(conn, "Lab 1 temperature", uuid)
        await add_sensor(conn, "Lab 1 temperature (older)", uuid, enabled=False)

        # pylint: disable-next=protected-access
        assert not await DatabaseLogger._insert_rows(conn, [(START, uuid, 0, 20)])
        assert await stored_rows(conn) == [(START, sensor_id, 20.0)]

    run(postgres_schema, scenario)


def test_insert_rows_full_batch(postgres_schema):
    """
    Test that a batch of the maximum size is written in a single statement, and that the returned indices of the
    skipped rows start at 0.
    """
    uuid = uuid4()

    async def scenario(conn: asyncpg.Connection) -> None:
        sensor_id = await add_sensor(conn, "Lab 1 temperature", uuid)
        rows: list[DatabaseRow] = [(START + timedelta(seconds=i), uuid, 0, i) for i in range(MAX_BATCH_SIZE)]
        rows[-1] = (START, uuid, 0, -1)  # A duplicate of the first row

        # pylint: disable-next=protected-access
        assert await DatabaseLogger._insert_rows(conn, rows) == {MAX_BATCH_SIZE - 1: False}
        stored = await stored_rows(conn)
        assert len(stored) == MAX_BATCH_SIZE - 1
        assert stored[0] == (START, sensor_id, 0.0)

    run(postgres_schema, scenario)


def test_insert_events_falls_back_to_single_rows(postgres_schema, caplog):
    """
    Test that the good events are stored and the bad ones are logged, if the database rejects the batch: a value, that
    is missing (NULL), is not a number or does not fit into a double precision column.
    """
    uuid = uuid4()
    events = [
        create_event(uuid, 0),
        create_event(uuid, 1, value=None),
        create_event(uuid, 2, value="warm"),
        create_event(uuid, 3, value=Decimal("1e400")),
        create_event(uuid, 4),
    ]

    async def scenario(conn: asyncpg.Connection) -> None:
        sensor_id = await add_sensor(conn, "Lab 1 temperature", uuid)

        # pylint: disable-next=protected-access
        await DatabaseLogger()._insert_events(conn, events)

        assert await stored_rows(conn) == [
            (START, sensor_id, 0.0),
            (START + timedelta(seconds=4), sensor_id, 4.0),
        ]

    run(postgres_schema, scenario)

    assert [record.getMessage() for record in caplog.records] == [
        f"Invalid data received ({event}). Dropping it." for event in events[1:4]
    ]


def test_insert_events_logs_skipped_events(postgres_schema, caplog):
    """
    Test that duplicates are logged as warnings and the events of unknown or disabled sensors with the debug level only.
    """
    temperature, disabled, unknown = uuid4(), uuid4(), uuid4()
    events = [
        create_event(temperature, 0),
        create_event(disabled, 0),
        create_event(unknown, 0),
        create_event(temperature, 0),
    ]

    async def scenario(conn: asyncpg.Connection) -> None:
        sensor_id = await add_sensor(conn, "Lab 1 temperature", temperature)
        await add_sensor(conn, "Lab 2 temperature", disabled, enabled=False)

        with caplog.at_level(logging.DEBUG, logger="database_logger"):
            # pylint: disable-next=protected-access
            await DatabaseLogger()._insert_events(conn, events)

        assert await stored_rows(conn) == [(START, sensor_id, 0.0)]

    run(postgres_schema, scenario)

    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (logging.DEBUG, f"Storing event: ({events[0]})."),
        (logging.DEBUG, f"Data of an unknown or disabled sensor received ({events[1]}). Dropping it."),
        (logging.DEBUG, f"Data of an unknown or disabled sensor received ({events[2]}). Dropping it."),
        (logging.WARNING, f"Duplicate data received ({events[3]}). Dropping it."),
    ]


def test_insert_events_retry(postgres_schema, caplog):
    """
    Test that writing a batch again, after the first write was interrupted, stores the events, that are missing, and
    does not warn about the ones, that the first write has already stored.
    """
    uuid = uuid4()
    events = [create_event(uuid, i) for i in range(3)]

    async def scenario(conn: asyncpg.Connection) -> None:
        sensor_id = await add_sensor(conn, "Lab 1 temperature", uuid)
        # The first write got through for the first event only
        # pylint: disable-next=protected-access
        await DatabaseLogger()._insert_events(conn, events[:1])
        caplog.clear()

        with caplog.at_level(logging.DEBUG, logger="database_logger"):
            # pylint: disable-next=protected-access
            await DatabaseLogger()._insert_events(conn, events, is_retry=True)

        assert await stored_rows(conn) == [(START + timedelta(seconds=i), sensor_id, float(i)) for i in range(3)]

    run(postgres_schema, scenario)

    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (
            logging.DEBUG,
            f"Data already stored, probably by the write that was interrupted ({events[0]}). Dropping it.",
        ),
        (logging.DEBUG, f"Storing event: ({events[1]})."),
        (logging.DEBUG, f"Storing event: ({events[2]})."),
    ]


def test_logger_waits_for_the_migration(postgres_legacy_schema, monkeypatch, tmp_path, caplog):
    """
    Test that the consumer, with a login that has only the privileges the README lists, refuses to write to a database,
    that was not migrated yet, and writes the events, once it was migrated. It can read the schema version, because the
    migration log is readable by everybody. A migration, that changes nothing, stands in for those of the logger.
    """
    write_migration(tmp_path, ADD_GADGETS)
    load = schema_migrations.load_migrations
    monkeypatch.setattr(schema_migrations, "load_migrations", lambda _path=None: load(tmp_path))
    uri = urlsplit(postgres_legacy_schema)
    role = f"kraken_logger_{uuid4().hex}"
    uuid = uuid4()
    run_sql(
        postgres_legacy_schema,
        f"""
        CREATE ROLE {role} LOGIN PASSWORD 'logger-test-password';
        GRANT SELECT, INSERT ON sensor_data TO {role};
        GRANT SELECT ON sensors TO {role};
        INSERT INTO sensors (label, uuid) VALUES ('Lab 1 temperature', '{uuid}');
        """,
    )
    config = DatabaseParams.model_validate(
        {
            "host": f"{uri.hostname}:{uri.port}",
            "username": role,
            "password": "logger-test-password",
            "database": uri.path.lstrip("/"),
        }
    )

    async def scenario() -> None:
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait(create_event(uuid, 0))

        async def migrate_when_refused() -> None:
            while "Refusing to write" not in caplog.text:
                await asyncio.sleep(0.01)
            conn = await asyncpg.connect(postgres_legacy_schema)
            try:
                await migrate(conn, path=tmp_path)
            finally:
                await conn.close()
            await queue.join()

        consumer = DatabaseLogger().mqtt_consumer(queue, config, "worker 0", reconnect_interval=0.1)
        await run_until(consumer, migrate_when_refused())

    try:
        with caplog.at_level(logging.INFO, logger="database_logger"):
            asyncio.run(scenario())
        run(postgres_legacy_schema, lambda conn: check_stored(conn, 1))
    finally:
        run_sql(postgres_legacy_schema, f"DROP OWNED BY {role}; DROP ROLE {role};")

    refusals = [record.getMessage() for record in caplog.records if "Refusing" in record.getMessage()]
    assert refusals[0].startswith(
        f"Refusing to write to the database '{config.database}' at '{uri.hostname}:{uri.port}'. The database was not"
        " migrated yet"
    )


async def check_stored(conn: asyncpg.Connection, count: int) -> None:
    """Check the number of rows stored."""
    assert len(await stored_rows(conn)) == count
