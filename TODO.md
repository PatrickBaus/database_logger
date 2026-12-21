# TODO

## Report to asyncpg: a lost connection is hidden by the transaction

In asyncpg 0.32.0, a transaction block (`async with connection.transaction():`) replaces the error of a lost connection
(e.g. `ConnectionDoesNotExistError`) with
`InterfaceError: cannot call Transaction.__aexit__(): the underlying connection is closed`. `Transaction.__aexit__`
checks the connection first and raises, while the original error is only kept as `__context__`. The rollback is not
needed, because the database rolls the transaction back with the session. asyncpg already skips the rollback when a
pool releases the connection (`GeneratorExit`, MagicStack/asyncpg#232).

Proposal for upstream: if the block raised and the connection is closed, re-raise the original error instead of the
`InterfaceError`.

Reproduce: start a transaction, terminate the backend with `pg_terminate_backend()` from a second connection, run a
query in the block and look at the error that leaves the block.

The migration runner (`schema_migrations.py`) works around this with its own transaction helper, which rolls back only
on an open connection. Remove the workaround once asyncpg is fixed.
