"""
Add the rollups `sensor_data_5m` and `sensor_data_1h` and the function `sensor_series()`, so that ranges of 30 days
to a year are read from few rows instead of the raw data.

- The rollups are continuous aggregates with the average, minimum, maximum and number of the values of each sensor per
  5 minutes and per hour. `sensor_data_1h` is computed from `sensor_data_5m`, its average weighted by the number of
  values, so that it equals the average of the raw values. TimescaleDB refreshes them in the background, every 5 minutes
  and every hour, up to 8 days back, so that a backlog the logger writes late is included. The latest data, which is not
  refreshed yet, is read from the raw data (real-time aggregation). The rollups are compressed after 10 days, after
  their refresh window. TimescaleDB indexes them by (sensor_id, bucket) itself.
- `sensor_series(label, from, to, bucket_width, fill_gaps)` returns the average of a sensor per bucket for a chart. By
  default (`fill_gaps => true`), every bucket of the range is returned, like `time_bucket_gapfill()` and `locf()` with
  the last value before the range. With `fill_gaps => false`, only the buckets with values are returned, like
  `time_bucket()`. It finds the sensor by its label among all rows, the disabled ones included, so that the data of a
  sensor and of its replacement form one series. It reads from the source, that fits the bucket width: under 5 minutes
  the raw data, under an hour `sensor_data_5m`, else `sensor_data_1h`.

The rollups start empty and are filled for the data, that is older than the refresh window, by
`python3 migrate.py backfill`. Until then, they cover the last 8 days, once TimescaleDB has refreshed them.

On a plain PostgreSQL without the timescaledb extension, there is nothing to do.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import logging

import asyncpg

# Shipped disabled, like the baseline before it: it is tested with a dry run at each start, before it is enabled.
ENABLED = False

CREATE_ROLLUPS = """
    CREATE MATERIALIZED VIEW sensor_data_5m WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
        SELECT sensor_id, time_bucket(INTERVAL '5 minutes', "time") AS bucket,
            avg(value) AS avg, min(value) AS min, max(value) AS max, count(*) AS count
        FROM sensor_data
        GROUP BY sensor_id, bucket
    WITH NO DATA;
    CREATE MATERIALIZED VIEW sensor_data_1h WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
        SELECT sensor_id, time_bucket(INTERVAL '1 hour', bucket) AS bucket,
            sum(avg * count) / sum(count) AS avg, min(min) AS min, max(max) AS max, sum(count)::bigint AS count
        FROM sensor_data_5m
        GROUP BY sensor_id, time_bucket(INTERVAL '1 hour', bucket)
    WITH NO DATA;

    SELECT add_continuous_aggregate_policy(
        'sensor_data_5m',
        start_offset => INTERVAL '8 days',
        end_offset => INTERVAL '5 minutes',
        schedule_interval => INTERVAL '5 minutes'
    );
    SELECT add_continuous_aggregate_policy(
        'sensor_data_1h',
        start_offset => INTERVAL '8 days',
        end_offset => INTERVAL '1 hour',
        schedule_interval => INTERVAL '1 hour'
    );

    ALTER MATERIALIZED VIEW sensor_data_5m SET (
        timescaledb.compress = true,
        timescaledb.compress_segmentby = 'sensor_id',
        timescaledb.compress_orderby = 'bucket DESC'
    );
    ALTER MATERIALIZED VIEW sensor_data_1h SET (
        timescaledb.compress = true,
        timescaledb.compress_segmentby = 'sensor_id',
        timescaledb.compress_orderby = 'bucket DESC'
    );
    SELECT add_compression_policy('sensor_data_5m', compress_after => INTERVAL '10 days');
    SELECT add_compression_policy('sensor_data_1h', compress_after => INTERVAL '10 days');
"""

CREATE_SENSOR_SERIES = """
    CREATE FUNCTION sensor_series(
        label text, time_from timestamptz, time_to timestamptz, bucket_width interval, fill_gaps boolean DEFAULT true
    )
    RETURNS TABLE ("time" timestamptz, value double precision)
    LANGUAGE plpgsql STABLE AS $function$
    DECLARE
        -- A sensor and the sensors, that it replaced, share the label
        ids integer[] := ARRAY(SELECT sensors.id FROM sensors WHERE sensors.label = sensor_series.label);
        -- No values are carried into the future
        finish timestamptz := least(time_to, now());
        previous double precision;
    BEGIN
        IF NOT fill_gaps THEN
            -- Only the buckets with values
            RETURN QUERY
            WITH source AS (
                -- The sum and the number of the values of the sensor in the source, that fits the bucket width. Only
                -- one part of the union is read, the others are skipped by their condition on the bucket width.
                SELECT data."time" AS bucket, data.value AS total, 1::bigint AS count
                FROM sensor_data AS data
                WHERE bucket_width < INTERVAL '5 minutes'
                    AND data.sensor_id = ANY(ids) AND data."time" >= time_from AND data."time" < finish
                UNION ALL
                SELECT rollup.bucket, rollup.avg * rollup.count, rollup.count
                FROM sensor_data_5m AS rollup
                WHERE bucket_width >= INTERVAL '5 minutes' AND bucket_width < INTERVAL '1 hour'
                    AND rollup.sensor_id = ANY(ids) AND rollup.bucket >= time_from AND rollup.bucket < finish
                UNION ALL
                SELECT rollup.bucket, rollup.avg * rollup.count, rollup.count
                FROM sensor_data_1h AS rollup
                WHERE bucket_width >= INTERVAL '1 hour'
                    AND rollup.sensor_id = ANY(ids) AND rollup.bucket >= time_from AND rollup.bucket < finish
            )
            SELECT time_bucket(bucket_width, source.bucket), sum(source.total) / sum(source.count)
            FROM source GROUP BY 1 ORDER BY 1;
            RETURN;
        END IF;
        -- Every bucket of the range. An empty one gets the value before it, the first ones the last value before the
        -- range.
        previous := (
            SELECT data.value FROM sensor_data AS data
            WHERE data.sensor_id = ANY(ids) AND data."time" < time_from
            ORDER BY data."time" DESC LIMIT 1
        );
        RETURN QUERY
            WITH source AS (
                -- The sum and the number of the values of the sensor in the source, that fits the bucket width. Only
                -- one part of the union is read, the others are skipped by their condition on the bucket width.
                SELECT data."time" AS bucket, data.value AS total, 1::bigint AS count
                FROM sensor_data AS data
                WHERE bucket_width < INTERVAL '5 minutes'
                    AND data.sensor_id = ANY(ids) AND data."time" >= time_from AND data."time" < finish
                UNION ALL
                SELECT rollup.bucket, rollup.avg * rollup.count, rollup.count
                FROM sensor_data_5m AS rollup
                WHERE bucket_width >= INTERVAL '5 minutes' AND bucket_width < INTERVAL '1 hour'
                    AND rollup.sensor_id = ANY(ids) AND rollup.bucket >= time_from AND rollup.bucket < finish
                UNION ALL
                SELECT rollup.bucket, rollup.avg * rollup.count, rollup.count
                FROM sensor_data_1h AS rollup
                WHERE bucket_width >= INTERVAL '1 hour'
                    AND rollup.sensor_id = ANY(ids) AND rollup.bucket >= time_from AND rollup.bucket < finish
            )
            SELECT
                time_bucket_gapfill(bucket_width, source.bucket, time_from, finish),
                locf(sum(source.total) / sum(source.count), previous)
            FROM source GROUP BY 1 ORDER BY 1;
    END
    $function$;
"""

DROP_ALL = """
    DROP FUNCTION IF EXISTS sensor_series(text, timestamptz, timestamptz, interval, boolean);
    DROP MATERIALIZED VIEW IF EXISTS sensor_data_1h;
    DROP MATERIALIZED VIEW IF EXISTS sensor_data_5m;
"""


async def _has_timescaledb(connection: asyncpg.Connection) -> bool:
    """Return whether the timescaledb extension is installed in the database."""
    return await connection.fetchval("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')")


async def forward(connection: asyncpg.Connection) -> None:
    """Create the rollups, their policies and sensor_series(), if TimescaleDB is installed."""
    if not await _has_timescaledb(connection):
        logging.getLogger(__name__).info("The timescaledb extension is not installed. There are no rollups without it.")
        return
    await connection.execute(CREATE_ROLLUPS)
    await connection.execute(CREATE_SENSOR_SERIES)


async def backward(connection: asyncpg.Connection) -> None:
    """Drop sensor_series() and the rollups with their policies."""
    if not await _has_timescaledb(connection):
        return
    await connection.execute(DROP_ALL)
