"""
Make `sensor_series()` fast for a sensor without data in the requested range.

With `fill_gaps => true`, the function looks up the last value before the range. It did so for all sensors with the
label in one query, and PostgreSQL answered it by reading the values of every sensor backwards in time, until one of
them belonged to the label. This ends at once, if there is recent data, but reads millions of rows otherwise. The last
value is now looked up for each sensor on its own, so that the index on (sensor_id, time) is used. The result is the
same.

On a plain PostgreSQL without the timescaledb extension, there is nothing to do.
"""

# The names of the migrations start with a timestamp, and each migration contains its own version of the function
# pylint: disable=invalid-name,duplicate-code
import logging

import asyncpg

SENSOR_SERIES = """
    CREATE OR REPLACE FUNCTION sensor_series(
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
        previous := ({last_value});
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

# The last value of each sensor, then the latest of them
LAST_VALUE_PER_SENSOR = """
            SELECT latest.value
            FROM unnest(ids) AS sensor(id)
            CROSS JOIN LATERAL (
                SELECT data."time", data.value FROM sensor_data AS data
                WHERE data.sensor_id = sensor.id AND data."time" < time_from
                ORDER BY data."time" DESC LIMIT 1
            ) AS latest
            ORDER BY latest."time" DESC LIMIT 1
        """

# The latest value of all sensors at once
LAST_VALUE_OF_ALL = """
            SELECT data.value FROM sensor_data AS data
            WHERE data.sensor_id = ANY(ids) AND data."time" < time_from
            ORDER BY data."time" DESC LIMIT 1
        """


async def _has_timescaledb(connection: asyncpg.Connection) -> bool:
    """Return whether the timescaledb extension is installed in the database."""
    return await connection.fetchval("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')")


async def forward(connection: asyncpg.Connection) -> None:
    """Look up the last value before the range per sensor, if TimescaleDB is installed."""
    if not await _has_timescaledb(connection):
        logging.getLogger(__name__).info("The timescaledb extension is not installed. There is no sensor_series().")
        return
    await connection.execute(SENSOR_SERIES.format(last_value=LAST_VALUE_PER_SENSOR))


async def backward(connection: asyncpg.Connection) -> None:
    """Look up the last value before the range of all sensors at once."""
    if not await _has_timescaledb(connection):
        return
    await connection.execute(SENSOR_SERIES.format(last_value=LAST_VALUE_OF_ALL))
