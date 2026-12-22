"""
Fill the rollups (continuous aggregates) of the sensor data database with the data, that TimescaleDB does not refresh
by itself: the data older than their refresh window, i.e. the data written before the rollups were added, and late data
in old ranges. The logger does it in the background at each start, if the migration login is set, and
`python3 migrate.py backfill` does it by hand.

The rollups are refreshed one window of a week at a time, so that years of data are not refreshed in a single, long
transaction, and a rollup computed from another one after it. TimescaleDB keeps track of the ranges, that are up to
date, so a window, that is, is skipped within milliseconds. Only the first run after the rollups were added takes long.
"""

import logging
import time
from datetime import datetime, timedelta

import asyncpg

BACKFILL_WINDOW = timedelta(days=7)

HAS_TIMESCALEDB_QUERY = "SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')"
# The continuous aggregates and the hypertable each one is computed from: a table, or the hypertable, that holds the
# data of another continuous aggregate
CONTINUOUS_AGGREGATES_QUERY = """
    SELECT
        format('%I.%I', view_schema, view_name) AS name,
        format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) AS materialization,
        format('%I.%I', hypertable_schema, hypertable_name) AS source
    FROM timescaledb_information.continuous_aggregates
"""
# The start of the oldest chunk of a hypertable, i.e. of its data
SOURCE_START_QUERY = """
    SELECT min(range_start) FROM timescaledb_information.chunks
    WHERE format('%I.%I', hypertable_schema, hypertable_name) = $1
"""
# Cannot run in a transaction. An end of NULL refreshes up to the latest data.
REFRESH_STATEMENT = "CALL refresh_continuous_aggregate($1::regclass, $2::timestamptz, $3::timestamptz)"
# The notice of TimescaleDB, when a refresh had nothing to do
UP_TO_DATE_NOTICE = "is already up-to-date"


def _refresh_order(aggregates: list[asyncpg.Record]) -> list[asyncpg.Record]:
    """Sort the continuous aggregates, so that each one comes after the one it is computed from."""
    by_materialization = {aggregate["materialization"]: aggregate for aggregate in aggregates}

    def depth(aggregate: asyncpg.Record) -> int:
        levels = 0
        while aggregate["source"] in by_materialization:
            aggregate = by_materialization[aggregate["source"]]
            levels += 1
        return levels

    return sorted(aggregates, key=lambda aggregate: (depth(aggregate), aggregate["name"]))


def _windows(start: datetime, end: datetime) -> list[tuple[datetime, datetime | None]]:
    """Split the time from `start` on into windows of BACKFILL_WINDOW. The last one is open, up to the latest data."""
    windows: list[tuple[datetime, datetime | None]] = []
    while start + BACKFILL_WINDOW < end:
        windows.append((start, start + BACKFILL_WINDOW))
        start += BACKFILL_WINDOW
    windows.append((start, None))
    return windows


async def _fill(
    connection: asyncpg.Connection, name: str, source: str, notices: list[str], progress_level: int
) -> tuple[int, int]:
    """
    Fill the continuous aggregate `name` with the data of its hypertable `source`, one window at a time.

    Returns
    -------
    tuple of int and int
        The number of windows, that needed a refresh, and the number of all windows
    """
    logger = logging.getLogger(__name__)
    start = await connection.fetchval(SOURCE_START_QUERY, source)
    if start is None:
        logger.log(progress_level, "There is no data to fill %s with.", name)
        return 0, 0
    windows = _windows(start, await connection.fetchval("SELECT now()"))
    refreshed = 0
    for number, (window_start, window_end) in enumerate(windows, start=1):
        notices.clear()
        await connection.execute(REFRESH_STATEMENT, name, window_start, window_end)
        up_to_date = any(UP_TO_DATE_NOTICE in notice for notice in notices)
        refreshed += not up_to_date
        logger.log(
            progress_level,
            "%s %s up to %s (%i of %i).",
            "Checked" if up_to_date else "Filled",
            name,
            "the latest data" if window_end is None else f"{window_end:%Y-%m-%d %H:%M %Z}",
            number,
            len(windows),
        )
    return refreshed, len(windows)


async def backfill(connection: asyncpg.Connection, progress_level: int = logging.INFO) -> None:
    """
    Fill the continuous aggregates with all the data of their sources, one window of BACKFILL_WINDOW at a time, each
    after the one it is computed from. It is safe to run again, and the logger may keep writing meanwhile.

    Parameters
    ----------
    connection: asyncpg.Connection
        The connection to the database with the login, that owns the rollups. It must not be in a transaction.
    progress_level: int
        The log level of the progress, one message per window, and of the messages, that there is nothing to fill. The
        start and the summary are always logged as INFO.
    """
    logger = logging.getLogger(__name__)
    if not await connection.fetchval(HAS_TIMESCALEDB_QUERY):
        logger.log(progress_level, "The timescaledb extension is not installed, so there are no rollups to fill.")
        return
    aggregates = _refresh_order(await connection.fetch(CONTINUOUS_AGGREGATES_QUERY))
    if not aggregates:
        logger.log(progress_level, "There are no rollups to fill. They are added by a migration.")
        return

    # The notices of the database during a refresh
    notices: list[str] = []

    def on_notice(_connection: asyncpg.Connection, message: asyncpg.PostgresLogMessage) -> None:
        notices.append(message.message)

    logger.info(
        "Filling the rollups %s with the data, that TimescaleDB does not refresh by itself. The first time, this takes"
        " long.",
        ", ".join(aggregate["name"] for aggregate in aggregates),
    )
    started = time.monotonic()
    refreshed = total = 0
    connection.add_log_listener(on_notice)
    try:
        for aggregate in aggregates:
            aggregate_refreshed, aggregate_total = await _fill(
                connection, aggregate["name"], aggregate["source"], notices, progress_level
            )
            refreshed += aggregate_refreshed
            total += aggregate_total
    finally:
        connection.remove_log_listener(on_notice)
    logger.info(
        "Filled the rollups in %s: %i of %i weeks needed a refresh.",
        timedelta(seconds=round(time.monotonic() - started)),
        refreshed,
        total,
    )
