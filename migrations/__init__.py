"""
The schema migrations of the sensor data database. They are applied by the logger at startup or by `migrate.py`, see
schema_migrations.py.

Each migration is a module named `<YYYY-MM-DDTHHMMSSZ>_<name>.py` after the time it was written in ISO 8601 (UTC),
copied from `_template.py`:

    cp migrations/_template.py "migrations/$(date -u +%Y-%m-%dT%H%M%SZ)_add_label_index.py"

The migrations are applied in the order of their names. Modules, whose names start with an underscore, like this one,
are skipped.

`forward(connection)` migrates the database to the new schema, `backward(connection)` back to the previous one. The
runner has opened a transaction on the asyncpg connection, so do not commit, and raise an error to roll the migration
back. A migration must not import the statements of the logger, because they change with the schema, while a migration
must work on the schema it was written for, forever. It must work on a plain PostgreSQL as well, i.e. skip the steps,
that need TimescaleDB, if the extension is not installed.

Some statements cannot run in a transaction. They go into the optional `after_forward(connection)` and
`after_backward(connection)`, which run after the commit, one statement per `connection.execute()`, because PostgreSQL
runs several statements sent at once in a transaction. They must be safe to run again: `after_forward()` of the current
migration runs again on each migration run, in case it was interrupted. With TimescaleDB 2.32, these are
`CALL refresh_continuous_aggregate(...)` and `CREATE MATERIALIZED VIEW ... WITH (timescaledb.continuous)` without
`WITH NO DATA`, and in PostgreSQL e.g. `CREATE INDEX CONCURRENTLY`. A continuous aggregate, also one on top of another,
its policies, `set_chunk_time_interval()`, the compression settings and `add_compression_policy()` can be created in the
transaction. So create a continuous aggregate `WITH NO DATA` in `forward()` and refresh it in `after_forward()`.

`ENABLED = False` ships a migration disabled, see `_template.py`. A migration is not tested one by one: check it against
a real database with `python3 migrate.py forward --dry-run`. tests/test_migration_modules.py checks all migrations.
"""
