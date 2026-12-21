"""
The schema migrations of the sensor data database. They are applied by the logger at startup or by `migrate.py`, see
schema_migrations.py.

Each migration is a module named `<YYYY-MM-DDTHHMMSSZ>_<name>.py` after the time it was written in ISO 8601 (UTC),
copied from `_template.py`. The migrations are applied in the order of their names. Modules, whose names start with an
underscore, like this one, are skipped. See the README for how to write a migration.
"""
