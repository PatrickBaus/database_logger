[![GitHub release](https://img.shields.io/github/release/PatrickBaus/database_logger.svg)](https://github.com/PatrickBaus/database_logger/releases/latest)
[![CI](https://github.com/PatrickBaus/database_logger/actions/workflows/ci.yml/badge.svg)](https://github.com/PatrickBaus/database_logger/actions/workflows/ci.yml)
[![Update Python](https://github.com/PatrickBaus/database_logger/actions/workflows/update-python.yml/badge.svg)](https://github.com/PatrickBaus/database_logger/actions/workflows/update-python.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/PatrickBaus/database_logger/python-coverage-comment-action-data/endpoint.json)](https://github.com/PatrickBaus/database_logger/tree/python-coverage-comment-action-data)
[![code style](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![License: GPL v3](https://img.shields.io/badge/License-GPL%20v3-blue.svg)](LICENSE)
[![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=flat&logo=docker&logoColor=white)](https://github.com/PatrickBaus/database_logger/pkgs/container/database_logger)
# LabKraken Database Logger
This is a simple Python asyncio database logger for the [LabKraken](https://github.com/PatrickBaus/sensorDaemon) data
acquisition daemon. It can connect to an [MQTT](https://en.wikipedia.org/wiki/MQTT) broker and stream the data into a
[PostgreSQL](https://www.postgresql.org/) or [Timescale](https://www.timescale.com/) database.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

## Contents

- [Setup](#setup)
- [... via `docker-compose`](#-via-docker-compose)
- [How to extend this image](#how-to-extend-this-image)
- [Environment Variables](#environment-variables)
- [Migrations of the sensor data database](#migrations-of-the-sensor-data-database)
- [Catching up after a reconnect](#catching-up-after-a-reconnect)
- [RabbitMQ](#rabbitmq)
- [Logging](#logging)
- [Dependencies](#dependencies)
- [Tests](#tests)
- [Versioning](#versioning)
- [Documentation](#documentation)
- [Authors](#authors)
- [License](#license)

<!-- END doctoc -->

## Setup
The `Kraken logger` is best installed via the Docker repository provided with this repository. Before it writes to a
database, the database must be at the schema of its version. Create the tables, or adopt the tables of an existing
database, with [`migrate.py`](#migrations-of-the-sensor-data-database) before the first start and before each update.

## ... via [`docker-compose`](https://github.com/docker/compose)

Example `docker-compose.yml` for the `Kraken logger`:

```yaml
services:
  db-timescale-sensors:
    image: timescale/timescaledb
    container_name: db-timescale-sensors
    restart: always
    environment:
      POSTGRES_PASSWORD: example
    ports:
      - 5432:5432/tcp

  database_logger:
    image: ghcr.io/patrickbaus/database_logger
    container_name: database_logger
    restart: always
    depends_on:
      - db-timescale-sensors
    environment:
      DATABASE_HOST: db-timescale-sensors
      DATABASE_USER: kraken
      DATABASE_PASSWORD: kraken
      MQTT_HOST: my-mqtt-broker
```

## How to extend this image
The `Kraken logger` image can be configured in many ways and the example given above is a minimalistic example for
educational purposes only. The easiest way is to use environment variables.

## Environment Variables
The environment variables can be used to configure the connection options for both the [MQTT](https://en.wikipedia.org/wiki/MQTT)
server and the [PostgreSQL](https://www.postgresql.org/) server. For passwords, it is recommended to use
[docker secrets](https://docs.docker.com/engine/swarm/secrets/) and
the corresponding variable that ends with `_FILE`.

Every setting is read from its environment variable, or from a `.env` file in the working directory, if the variable is
not set. [`.env.example`](.env.example) lists all of them with their defaults; copy it with `cp .env.example .env` and
uncomment what you need. `.env` is ignored by git and not copied into the Docker image. Any setting can also be read
from a Docker secret file, whose path is given in the variable with the suffix `_FILE`, e.g.
`DATABASE_PASSWORD_FILE=/run/secrets/database_logger_password`. The file is preferred over the variable. A file, that
cannot be read, is ignored with a warning, and the variable without the suffix is used instead, if it is set. An empty
value means "not set".

The `Kraken logger` checks all settings, when it starts. If mandatory variables are missing or variables are not valid,
it logs all of them at once, by their names and without their values, and exits with status `1`. It exits with status
`0`, when it is stopped by a signal (`SIGTERM`, `SIGINT` or `SIGHUP`).

### `DATABASE_HOST`
This variable defines the hostname of the [PostgreSQL](https://www.postgresql.org/) database. It is a mandatory parameter. The syntax is either
 - `hostname` (e.g. `db-timescale-sensors`)
 - `hostname:port` (e.g. `db-timescale-sensors:5432`)

If no port is specified, the default port `5432` is used.

Do not put credentials into this variable (e.g. `user:password@hostname` or a `postgres://` URL). They belong in
`DATABASE_USER` and `DATABASE_PASSWORD` or their `_FILE` variants. If the value is not valid, the log
only says so when the logger starts. The value itself is never shown, to keep a misplaced password out of the log.

### `DATABASE_USER`
The username used for authentication to the database. This user should have minimal access privileges. The privileges
required are `SELECT` and `INSERT` on table `sensor_data` and `SELECT` on table `sensors`, and `SELECT` on the table
`schema_migrations`, to check the schema version. `migrate.py` grants the latter to everybody (`PUBLIC`), when it creates
the table, because it only holds the names of the migrations. The logger never changes the schema, so it does not need
any other privileges. The tables are changed by [`migrate.py`](#migrations-of-the-sensor-data-database) with a login of
its own. Using [docker secrets](https://docs.docker.com/engine/swarm/secrets/) is the preferred way though and any
password set via secrets will take precedence.

### `DATABASE_USER_FILE`
The mount point of the Docker secret from which the `DATABASE_USER` will be read. Using Docker secrets is a secure way
to inject a secret into a container as it is not part of the Docker image and cannot be extracted when the container is
shut down. An example implementing [docker secrets](https://docs.docker.com/engine/swarm/secrets/) is shown below.

```yaml
services:
  database_logger:
    image: ghcr.io/patrickbaus/database_logger
    container_name: database_logger
    restart: always
    depends_on:
      - db-timescale-sensors
    environment:
      DATABASE_HOST: db-timescale-sensors
      DATABASE_USER_FILE: /run/secrets/database_logger_user
      DATABASE_PASSWORD_FILE: /run/secrets/database_logger_password
      MQTT_HOST: my-mqtt-broker
    secrets:
      - database_logger_user
      - database_logger_password

secrets:
  database_logger_user:
    file: ./docker-database_logger_user.secret
  database_logger_password:
    file: ./docker-database_logger_password.secret
```

The file `docker-database_logger_user.secret` is located in the same folder as the `docker-compose.yml` file and
contains the user password as a simple string. This file will be mounted into the docker container at runtime to provide
access to the password.

### `DATABASE_PASSWORD`
The password used for authenticating the `DATABASE_USER`. Using [docker secrets](https://docs.docker.com/engine/swarm/secrets/)
is the preferred way though and any password set via secrets will take precedence.

### `DATABASE_PASSWORD_FILE`
The mount point of the Docker secret from which the `DATABASE_PASSWORD` will be read. Using Docker secrets is a secure
way to inject a secret into a container as it is not part of the Docker image and cannot be extracted when the container
is shut down. An example can be found [above](#database_user_file).

### `DATABASE_NAME`
The name of the database that contains the two tables `sensors` and `sensor_data`. By default, this is `sensors`

### `DATABASE_COMMAND_TIMEOUT`
The time in seconds the database has to answer a query. By default, this is `60`. If there is no answer in time, the
connection is considered broken, e.g. because the database host was powered off or a firewall dropped the connection.
The logger then reconnects and writes the data again. Writing normally takes milliseconds, so there is no need to change
it, unless the database is known to block writes for longer. The same time limits each attempt to connect to the
database. [`migrate.py`](#migrations-of-the-sensor-data-database) uses it only to connect, because a migration may take
much longer than writing data.

### `MIGRATION_DATABASE_USER`
The login, that owns the tables and applies the migrations with
[`migrate.py`](#migrations-of-the-sensor-data-database). It is only read by `migrate.py`, which needs it, and never by
the logger. See [The migration login](#the-migration-login) for its privileges. It can be read from a Docker secret
file with `MIGRATION_DATABASE_USER_FILE` as well.

### `MIGRATION_DATABASE_PASSWORD`
The password of `MIGRATION_DATABASE_USER`. Prefer a Docker secret file with `MIGRATION_DATABASE_PASSWORD_FILE`.

### `MQTT_HOST`
The hostname(s) of the [MQTT](https://en.wikipedia.org/wiki/MQTT) broker used to publish the sensor data. Multiple hostnames can be supplied to connect
to a cluster. The hosts are cycled through until a connection is successful. The syntax is either
 - `hostname` (e.g. `my-mqtt-broker`)
 - `hostname:port` (e.g. `my-mqtt-broker:1883`)
 - `hostname1,hostname2` (e.g. `my-mqtt-broker1,my-mqtt-broker2`)
 - `hostname1:port1,hostname2` (e.g. `my-mqtt-broker1:1234,my-mqtt-broker2`)

If a list of hostnames is given, the hosts must be separated by commas. Each host can have a different port or use the
default port. If no port is specified, the default port `1883` is used.

Do not put credentials into this variable (e.g. `user:password@hostname` or an `mqtt://` URL). They belong in
`MQTT_CLIENT_USER` and `MQTT_CLIENT_PASSWORD` or their `_FILE` variants. If a host is not valid, the log
only says which host of the list it is when the logger starts. The host itself is never shown, to keep a misplaced
password out of the log.

### `MQTT_CLIENT_USER`
The username used for authentication to the [MQTT](https://en.wikipedia.org/wiki/MQTT) broker. This variable is
optional. If it is not set, the `Kraken logger` connects without authentication. The user only needs the permission to
subscribe to the topics below `sensors/`. If the broker rejects the subscription, the `Kraken logger` logs an error,
disconnects and tries again.

### `MQTT_CLIENT_USER_FILE`
The mount point of the Docker secret from which the `MQTT_CLIENT_USER` will be read. A username set via secrets takes
precedence over `MQTT_CLIENT_USER`. It works the same way as [`DATABASE_USER_FILE`](#database_user_file).

### `MQTT_CLIENT_PASSWORD`
The password used for authenticating the `MQTT_CLIENT_USER`. This variable is optional. Using
[docker secrets](https://docs.docker.com/engine/swarm/secrets/) is the preferred way though and any password set via
secrets will take precedence.

### `MQTT_CLIENT_PASSWORD_FILE`
The mount point of the Docker secret from which the `MQTT_CLIENT_PASSWORD` will be read. It works the same way as
[`DATABASE_PASSWORD_FILE`](#database_password_file).

### `MQTT_CLIENT_ID`
If the [MQTT](https://en.wikipedia.org/wiki/MQTT) broker supports persistent sessions an `MQTT_CLIENT_ID` can be set to
make sure there is no data loss during reconnects. LabKraken publishes all messages with a
[quality of service](https://en.wikipedia.org/wiki/MQTT#Quality_of_service) (`QOS`) tag set to `2`. This means that
all subscribers will receive a message exactly once. Using a custom client id ensures that the messages will get
delivered as soon as a disconnected client comes back online. The broker will store the messages for the client until
that happens. By default, a random client id is used and persistence is not enabled.

### `LOG_LEVEL`
Changes the logging verbosity of the `Kraken logger`. The options are taken from the
[Python logging](https://docs.python.org/3/library/logging.html#levels) module and can be set `DEBUG`, `INFO`, `WARNING`,
`ERROR`, `CRITICAL`. The default log level is `INFO`. For more details see [Logging](#logging).
The old name `APPLICATION_LOG_LEVEL` is no longer read. Rename it to `LOG_LEVEL`.

## Migrations of the sensor data database
The schema of the database, i.e. the tables `sensors` and `sensor_data`, is created and changed by the migrations in
[`migrations/`](migrations). The logger only writes to a database at the schema of its version, and never changes the
schema itself.

### How the migrations are applied
The migrations are applied by hand with [`migrate.py`](migrate.py), never by the logger. `migrate.py` applies them in
the order of their names, each in a transaction of its own. PostgreSQL changes the schema in a transaction as well, so a
migration, that fails, leaves no trace and the migrations before it stay applied. The table `schema_migrations` records
each migration in the same transaction, so a migration is either applied and recorded, or neither. The last one is
marked as the current one.

* Only one `migrate.py` migrates the database at a time. It holds a PostgreSQL advisory lock, while it migrates. Another
  one, that starts at the same time, waits and then finds the database up to date. The database releases the lock, if
  the connection of `migrate.py` is lost.
* If the database was migrated by a newer version of the logger, i.e. `schema_migrations` names a migration unknown to
  this version, `migrate.py` refuses to change it, instead of applying the migrations again.
* The first migration, the baseline, creates the tables on an empty database. `sensor_data` becomes a hypertable
  partitioned by `time` into chunks of 30 days, if the [TimescaleDB](https://www.timescale.com/) extension is installed
  in the database, and a plain table otherwise. `migrate.py` does not install the extension, because that needs a
  superuser. Install it before the first migration, if it is missing: `CREATE EXTENSION IF NOT EXISTS timescaledb;`.
* A database created before the migrations already has these tables. The baseline adopts them unchanged, if their
  columns, the primary key, the foreign key and the unique indexes match the schema. Otherwise, it fails, lists the
  differences and changes nothing, so that they can be fixed by hand. Migrating the baseline back keeps the tables and
  the data, it only sets the schema version back.

When the logger connects to the database, also after a reconnect, it checks the current migration in
`schema_migrations`. If the database was not migrated yet, or is at an older schema, the logger logs an error, that
says to run `migrate.py forward`. If it was migrated by a newer version, the logger logs, that it must be updated.
Either way, the logger does not write to the database, keeps the events it receives and tries again every few seconds.
It starts writing, once the database is at its schema. A logger, that is connected, notices a migration only when it
reconnects.

So to update the logger, migrate the database with the new version first, then restart the logger. E.g. with the
settings of `migrate.py` (see below) in a file `migration.env`, that only you can read:

```bash
docker compose pull database_logger
docker run --rm --network <network of the database> --env-file migration.env \
  ghcr.io/patrickbaus/database_logger python3 migrate.py forward
docker compose up -d database_logger
```

To go back to an older version of the logger, migrate the database back with the newer version, which knows the
migrations to undo, then start the older version.

### Running `migrate.py`
[`migrate.py`](migrate.py) connects to the database of the logger (`DATABASE_HOST`, `DATABASE_NAME`) with the
[migration login](#the-migration-login) `MIGRATION_DATABASE_USER` and `MIGRATION_DATABASE_PASSWORD`, or their `_FILE`
variants. It reads them like the logger reads its settings, from the environment, secret files or a `.env` file. The
login of the logger is not used. Run it in the working directory of the Docker image or of the repository:

```bash
python3 migrate.py status                                 # The migration of the database and the one of this version
python3 migrate.py forward                                # Apply the new migrations
python3 migrate.py back 2026-12-20T233636Z_baseline       # Undo the migrations after this one
python3 migrate.py back initial                           # Undo all migrations
```

With Docker, run it in the container of the logger, adding the migration login, or in a container of its own in the
network of the database, e.g. with `DATABASE_HOST`, `DATABASE_NAME` and the migration login in a file `migration.env`:

```bash
docker exec -it \
  -e MIGRATION_DATABASE_USER=kraken_owner \
  -e MIGRATION_DATABASE_PASSWORD_FILE=/run/secrets/database_owner_password \
  database_logger python3 migrate.py forward
docker run --rm -it --network <network of the database> --env-file migration.env \
  ghcr.io/patrickbaus/database_logger python3 migrate.py status
```

`migrate.py` exits with status `0` on success and `1` on an error, e.g. missing settings, a database, that cannot be
reached, or a migration, that fails. The errors are logged without a traceback. It waits as long as another `migrate.py`
holds the lock, and a migration may take long on a large table. Stop it with `Ctrl+C`, the migration, that is running,
is rolled back.

### The migration login
The migration login owns the tables, because only the owner may change them. Create it besides the minimal login of the
logger and make it the owner of the database, so that it may create the tables in the schema `public`:

```sql
CREATE ROLE kraken_owner LOGIN PASSWORD 'change-me';
CREATE ROLE kraken LOGIN PASSWORD 'change-me-too';  -- DATABASE_USER of the logger
ALTER DATABASE sensors OWNER TO kraken_owner;
```

After the first `migrate.py forward`, grant the logger the privileges it needs, as the migration login:

```sql
GRANT SELECT, INSERT ON sensor_data TO kraken;
GRANT SELECT ON sensors TO kraken;
```

A database created before the migrations keeps its tables. Use the login, that owns them, as the migration login, or
transfer them as a superuser: `ALTER TABLE sensors OWNER TO kraken_owner; ALTER TABLE sensor_data OWNER TO
kraken_owner;`. The baseline itself only reads the catalog and creates `schema_migrations`, but the later migrations
change the tables.

### Writing a migration
Copy the template to a module named after the current time in ISO 8601 (UTC), e.g. `2026-01-01T120000Z`, and the
change. Modules starting with an underscore are skipped.

```bash
cp migrations/_template.py "migrations/$(date -u +%Y-%m-%dT%H%M%SZ)_add_label_index.py"
```

A migration defines two coroutine functions, that get an [asyncpg](https://magicstack.github.io/asyncpg/) connection:
`forward()` migrates the database to the new schema, `backward()` back to the previous one. `migrate.py` has opened a
transaction on the connection, so do not commit, and raise an error to roll the migration back. A migration must not
import the statements of the logger, because they change with the schema, while a migration must work on the schema it
was written for, forever. It must work on a plain PostgreSQL as well, i.e. skip the steps, that need TimescaleDB, if
the extension is not installed.

```python
async def forward(connection):
    await connection.execute("CREATE UNIQUE INDEX sensors_enabled_label_key ON sensors (label) WHERE enabled IS TRUE")


async def backward(connection):
    await connection.execute("DROP INDEX sensors_enabled_label_key")
```

Some statements cannot run in a transaction. Put them in the optional coroutine functions `after_forward(connection)`
and `after_backward(connection)`, which run after the commit. Send one statement per `connection.execute()`, because
PostgreSQL runs several statements sent at once in a transaction. They must be safe to run again: `after_forward()` of
the current migration runs again on each `migrate.py forward`, in case it was interrupted before it was done. With
TimescaleDB 2.32, these are `CALL refresh_continuous_aggregate(...)` and `CREATE MATERIALIZED VIEW ... WITH
(timescaledb.continuous)` without `WITH NO DATA`, and in PostgreSQL e.g. `CREATE INDEX CONCURRENTLY`. A continuous
aggregate, also one on top of another, its policies, `set_chunk_time_interval()`, the compression settings and
`add_compression_policy()` can be created in the transaction. So create a continuous aggregate `WITH NO DATA` in
`forward()` and refresh it in `after_forward()`.

The tests in [`tests/test_schema_migrations.py`](tests/test_schema_migrations.py) and
[`tests/test_baseline_migration.py`](tests/test_baseline_migration.py) run the migrations against a real database, see
[Tests](#tests). Test a new migration the same way.

## Catching up after a reconnect
If an [`MQTT_CLIENT_ID`](#mqtt_client_id) is set, the broker stores all messages while the `Kraken logger` is offline and
delivers them when it reconnects. The logger writes such a backlog to the database in batches of up to 1000 events,
so the time it takes to catch up is usually determined by the broker.

## RabbitMQ
The [RabbitMQ MQTT plugin](https://www.rabbitmq.com/docs/mqtt) limits the number of unacknowledged messages, that are
sent to a client at a time. The default limit is `10`, which slows down the delivery of a backlog considerably, if
there is any network latency between the broker and the logger. It is recommended to raise this limit in the
`rabbitmq.conf`:

```ini
mqtt.prefetch = 1000
```

The setting is applied to new connections.

## Logging
The database logger, by default, only logs connection attempts and errors. Events, that are dropped, because they
are malformed or already stored in the database, are logged as warnings. If writing to the database was interrupted,
e.g. by a lost connection, the events are written again and those, that the database had already stored, are only logged
with the `DEBUG` level. Setting the log level to `DEBUG` will print all
data events received and stored in the database, and the events, that are dropped, because their sensor is unknown or
disabled. To keep the log file from quickly growing to enormous size it is recommended to limit its size in the
`docker-compose.yml` file.

```yaml
services:
  database_logger:
    image: ghcr.io/patrickbaus/database_logger
    container_name: database_logger
    restart: always
    depends_on:
      - db-timescale-sensors
    logging:
      driver: "json-file"
      options:
        max-size: "10m"
        max-file: "3"
```

This example uses the default `jason-file` logger and limits the size of the logs to three files of at most 10 MB in
size. The three files will be rotated when full.

## Dependencies
Version ranges are declared in `pyproject.toml`. The Docker image and the CI install the exact, hash-checked versions
listed in `requirements.txt`, so a build cannot pick up a package file that was not reviewed.

`requirements.txt` is kept up to date automatically: the "Update requirements" workflow regenerates the file with the
newest versions `pyproject.toml` allows and opens a pull request when something changed. It runs whenever
`pyproject.toml` changes on the default branch (for example after a Dependabot pull request was merged), once a day
for new releases within the existing ranges, and on demand from the Actions tab.

After changing the dependencies in `pyproject.toml` yourself, regenerate the file in the same pull request with
[uv](https://docs.astral.sh/uv/):

```bash
python -m pip install --group lock
scripts/update-requirements.sh
```

## Tests
Set up the dependencies like the [CI/CD pipeline](.github/workflows/ci.yml) does and run the tests with
[pytest](https://docs.pytest.org/):

```bash
python3 -m pip install --require-hashes -r requirements.txt
python3 -m pip install --group test --group version
python3 -m setuptools_scm --force-write-version-files
pytest --cov
```

Most tests replace the database with a fake connection. The tests marked `postgres`, e.g. of the SQL statements of the
logger, need a real PostgreSQL server with the [TimescaleDB](https://www.timescale.com/) extension. Without one they are
skipped. With [Docker](https://www.docker.com/),
[`scripts/start-test-timescaledb.sh`](scripts/start-test-timescaledb.sh) builds
[`tests/timescaledb/Dockerfile`](tests/timescaledb/Dockerfile), starts it on the loopback interface and prints its URI.
The CI uses the same script, and Dependabot keeps the image of the Dockerfile up to date:

```bash
export KRAKEN_TEST_POSTGRES_URI="$(scripts/start-test-timescaledb.sh)"
pytest --cov
docker rm -f kraken-test-timescaledb
```

The data is kept in memory and lost, when the container is removed. Set `KRAKEN_TEST_POSTGRES_PORT` to use another port
than 5432. Any other server with TimescaleDB works as well, e.g.
`KRAKEN_TEST_POSTGRES_URI="postgresql://postgres:secret@127.0.0.1:5432/postgres"`, if the user may create databases.
Each test gets a database of its own with a unique name, that is dropped afterwards. The tests create the schema of the
production database with the migrations.
[`tests/schema_before_migrations.sql`](tests/schema_before_migrations.sql) is the schema of a production database
created by hand before the migrations, which the baseline migration must adopt unchanged. The CI sets
`KRAKEN_TEST_POSTGRES_REQUIRED=1`, so that these tests fail instead of being skipped, if the database is missing.
`pytest -m "not postgres"` leaves them out. The migrations are only covered by the tests against the database, so
without one `pytest --cov` reports a coverage below 100 %.

## Versioning
I use [SemVer](http://semver.org/) for versioning. For the versions available, see the
[tags on this repository](https://github.com/PatrickBaus/database_logger/tags).

The version is not stored in the source code. It is taken from the git tag by
[setuptools-scm](https://setuptools-scm.readthedocs.io/). To release a new version, push a new tag, e.g. `1.5.0`. The
Docker image built from it reports version 1.5.0. Commits after a tag get a development version like `1.5.1.dev3`.

When running the `Kraken logger` from a git checkout, write `_version.py` first:
```bash
python3 -m pip install --group version
python3 -m setuptools_scm --force-write-version-files
```

## Documentation
I use the [Numpydoc](https://numpydoc.readthedocs.io/en/latest/format.html) style for documentation.

## Authors
* **Patrick Baus** - *Initial work* - [PatrickBaus](https://github.com/PatrickBaus)

## License
This project is licensed under the GPL v3 license - see the [LICENSE](LICENSE) file for details.
