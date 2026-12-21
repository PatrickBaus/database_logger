"""
Store sensor_data in chunks of 7 days instead of 30, and compress the chunks older than 7 days.

- The chunks: new chunks cover 7 days. The existing chunks keep their 30 days.
- The compression: the values are segmented by `sensor_id` and ordered by `time DESC`, so that the data of a sensor, and
  its latest value before a time, are read from few rows. A policy of TimescaleDB compresses the chunks older than 7
  days in the background. The newer chunks, which the logger still writes to, stay uncompressed.

On a plain PostgreSQL without the timescaledb extension, there is nothing to do.

Migrating back removes the policy, decompresses all chunks, turns the compression off and makes new chunks 30 days long
again. Decompressing takes some time and needs the space of the uncompressed data.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import logging

import asyncpg

# Shipped disabled, like the baseline before it: it is tested with a dry run at each start, before it is enabled.
ENABLED = False

FORWARD = """
    SELECT set_chunk_time_interval('sensor_data', INTERVAL '7 days');
    ALTER TABLE sensor_data SET (
        timescaledb.compress,
        timescaledb.compress_segmentby = 'sensor_id',
        timescaledb.compress_orderby = 'time DESC'
    );
    SELECT add_compression_policy('sensor_data', compress_after => INTERVAL '7 days');
"""
BACKWARD = """
    SELECT remove_compression_policy('sensor_data', if_exists => true);
    SELECT decompress_chunk(chunk, if_compressed => true) FROM show_chunks('sensor_data') AS chunk;
    ALTER TABLE sensor_data SET (timescaledb.compress = false);
    SELECT set_chunk_time_interval('sensor_data', INTERVAL '30 days');
"""


async def _has_timescaledb(connection: asyncpg.Connection) -> bool:
    """Return whether the timescaledb extension is installed in the database."""
    return await connection.fetchval("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')")


async def forward(connection: asyncpg.Connection) -> None:
    """Shorten the chunks and compress the old ones, if TimescaleDB is installed."""
    if not await _has_timescaledb(connection):
        logging.getLogger(__name__).info("The timescaledb extension is not installed. There is nothing to compress.")
        return
    await connection.execute(FORWARD)


async def backward(connection: asyncpg.Connection) -> None:
    """Decompress the data and restore the chunks of 30 days, if TimescaleDB is installed."""
    if not await _has_timescaledb(connection):
        return
    await connection.execute(BACKWARD)
