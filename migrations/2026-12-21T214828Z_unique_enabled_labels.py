"""
Make the label unique among the enabled sensors: `sensors_enabled_label_key`, so that a label finds one sensor, that
writes data. A disabled sensor keeps its label, e.g. one, that was replaced by a new sensor with the same label, so that
the data of both can be shown as one series.

If enabled sensors share a label, the migration fails and lists them. Disable or rename them first.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import asyncpg

from schema_migrations import MigrationError

# Shipped disabled, like the baseline before it: it is tested with a dry run at each start, before it is enabled.
ENABLED = False

DUPLICATES_QUERY = """
    SELECT label, array_agg(id ORDER BY id) AS ids FROM sensors WHERE enabled IS TRUE
    GROUP BY label HAVING count(*) > 1 ORDER BY label
"""


async def forward(connection: asyncpg.Connection) -> None:
    """Create the unique index, unless enabled sensors share a label."""
    duplicates = await connection.fetch(DUPLICATES_QUERY)
    if duplicates:
        raise MigrationError(
            "Enabled sensors share a label. Disable or rename them first:\n"
            + "\n".join(f"  - {row['label']!r}: the sensors {', '.join(map(str, row['ids']))}" for row in duplicates)
        )
    await connection.execute("CREATE UNIQUE INDEX sensors_enabled_label_key ON sensors (label) WHERE enabled IS TRUE")


async def backward(connection: asyncpg.Connection) -> None:
    """Drop the unique index."""
    await connection.execute("DROP INDEX IF EXISTS sensors_enabled_label_key")
