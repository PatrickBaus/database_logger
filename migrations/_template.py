"""
<What this migration changes and why.>

Copy this template to a module named after the current time (UTC) and the change, e.g.
`cp migrations/_template.py "migrations/$(date -u +%Y-%m-%dT%H%M%SZ)_<name>.py"`. See "Migrations of the sensor data
database" in the README.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name,unused-argument
import asyncpg

# False ships the migration disabled: it is not applied yet, and the logger keeps using the schema before it. Instead, a
# warning says, that it is pending, and a dry run of it logs the issues it finds. Enable it in a later release. A
# disabled migration must not be followed by an enabled one.
ENABLED = True


async def forward(connection: asyncpg.Connection) -> None:
    """Migrate the database to the new schema. The runner has opened a transaction on the connection."""


async def backward(connection: asyncpg.Connection) -> None:
    """Migrate the database back to the previous schema. The runner has opened a transaction on the connection."""


# Optional: the statements, that cannot run in a transaction, e.g. `CALL refresh_continuous_aggregate(...)` or
# `CREATE INDEX CONCURRENTLY`. They run after the commit, one statement per `connection.execute()`, because PostgreSQL
# runs several statements sent at once in a transaction. They must be safe to run again.
# async def after_forward(connection: asyncpg.Connection) -> None:
# async def after_backward(connection: asyncpg.Connection) -> None:
