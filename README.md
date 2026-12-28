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
- [Reading the data of a sensor](#reading-the-data-of-a-sensor)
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
The `Kraken logger` is best installed via the Docker repository provided with this repository.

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
`DATABASE_PASSWORD_FILE=/run/secrets/database_logger_password`. The file is preferred over the variable. If the
file cannot be read or is empty, the variable without the suffix is used instead, with a warning. If that is not set
either, the `Kraken logger` does not start. An empty value means "not set".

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
required are `SELECT` and `INSERT` on table `sensor_data` and `SELECT` on table `sensors`. Using
[docker secrets](https://docs.docker.com/engine/swarm/secrets/) is the preferred way though and any password set via
secrets will take precedence.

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
database. The migrations use it only to connect.

### `MIGRATION_DATABASE_USER`
The login, that owns the tables and applies the [migrations](#migrations-of-the-sensor-data-database). If it is not set,
the logger skips the migrations. It can be read from `MIGRATION_DATABASE_USER_FILE` as well. Create it as a superuser
or the current owner of the tables:

```sql
CREATE ROLE kraken_migration LOGIN PASSWORD '<password>';
GRANT CONNECT ON DATABASE sensors TO kraken_migration;
GRANT USAGE, CREATE ON SCHEMA public TO kraken_migration;
ALTER TABLE sensors OWNER TO kraken_migration;
ALTER TABLE sensor_data OWNER TO kraken_migration;
```

### `MIGRATION_DATABASE_PASSWORD`
The password of `MIGRATION_DATABASE_USER`. Prefer a Docker secret file with `MIGRATION_DATABASE_PASSWORD_FILE`.

### `MQTT_HOST`
The hostname(s) of the [MQTT](https://en.wikipedia.org/wiki/MQTT) broker used to publish the sensor data. Multiple hostnames can be supplied to connect
to a cluster. The hosts are cycled through until a connection is successful. The syntax is either
 - `hostname` (e.g. `my-mqtt-broker`)
 - `hostname:port` (e.g. `my-mqtt-broker:1883`)
 - `hostname1,hostname2` (e.g. `my-mqtt-broker1,my-mqtt-broker2`)
 - `hostname1:port1,hostname2` (e.g. `my-mqtt-broker1:1234,my-mqtt-broker2`)
 - `mqtts://hostname` or `mqtts://hostname:port` for an encrypted connection (e.g. `mqtts://my-mqtt-broker`)

If a list of hostnames is given, the hosts must be separated by commas. Each host can have a different port or use the
default port. If no port is specified, the default port `1883` is used, or `8883` with `mqtts://`.

With `mqtts://`, the certificate of the broker is checked. If your own certificate authority signed it, set the
environment variable `SSL_CERT_FILE` to a file with the trusted certificates. It is not read from the `.env` file.

Do not put credentials into this variable (e.g. `user:password@hostname`). They belong in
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

### `MQTT_TLS_INSECURE`
For testing only: `true` turns off the check of the certificate with `mqtts://`. Anyone on the network can then pose as
the broker and read the password. The default is `false`.

### `MQTT_CLIENT_ID`
If the [MQTT](https://en.wikipedia.org/wiki/MQTT) broker supports persistent sessions an `MQTT_CLIENT_ID` can be set to
make sure there is no data loss during reconnects. LabKraken publishes all messages with a
[quality of service](https://en.wikipedia.org/wiki/MQTT#Quality_of_service) (`QOS`) tag set to `2`. This means that
all subscribers will receive a message exactly once. Using a custom client id ensures that the messages will get
delivered as soon as a disconnected client comes back online. The broker will store the messages for the client until
that happens. By default, a random client id is used and persistence is not enabled.

### `QUEUE_DIRECTORY`
If the `Kraken logger` is stopped, while the database is down, it saves the events, that are not in the database yet, in
this directory and writes them at the next start. The Docker image uses `/data`. Mount a volume there to keep the
events, when the container is replaced:

```yaml
services:
  database_logger:
    image: ghcr.io/patrickbaus/database_logger
    volumes:
      - database_logger_queue:/data

volumes:
  database_logger_queue:
```

The directory must exist and be writable by the user of the container (UID `5555`), and each logger needs its own. A new
named volume, as shown above, is writable for this user. If a directory of the host is mounted instead, create it before
the first start, because Docker creates a missing directory as `root`:

```bash
mkdir -p ./queue
sudo chown 5555:5555 ./queue
sudo chmod 750 ./queue
```

If the container runs as another user (`user:` in the `docker-compose.yml` file), use the UID and GID of that user. This
user cannot write to a new named volume either, so mount a directory of the host.

Outside of Docker, it is not set by default, and the events are lost.

### `LOG_LEVEL`
Changes the logging verbosity of the `Kraken logger`. The options are taken from the
[Python logging](https://docs.python.org/3/library/logging.html#levels) module and can be set `DEBUG`, `INFO`, `WARNING`,
`ERROR`, `CRITICAL`. The default log level is `INFO`. For more details see [Logging](#logging).
The old name `APPLICATION_LOG_LEVEL` is no longer read. Rename it to `LOG_LEVEL`.

## Migrations of the sensor data database
The tables are created and changed by the migrations in [`migrations/`](migrations). When the logger starts, it applies
the new ones with the [migration login](#migration_database_user), and stops, if one fails. Without the login, it skips
them, and only writes to a database at the schema of its version. A release can ship a migration disabled
(`ENABLED = False` in its module). It is not applied yet, but tested at each start by a dry run, that changes nothing and
only logs the issues. A later release enables it. [`migrate.py`](migrate.py) runs the migrations by hand:

```bash
python3 migrate.py status                              # The schema of the database, of this version, the pending ones
python3 migrate.py forward --dry-run                   # Test the new migrations, without changing anything
python3 migrate.py forward                             # Apply the new migrations
python3 migrate.py back initial                        # Undo all migrations
docker exec database_logger python3 migrate.py status  # In the container of the logger
```

## Reading the data of a sensor
The function `sensor_series(label, from, to, bucket_width, fill_gaps)` returns the average value of a sensor per time
bucket as the columns `time` and `value`. It needs TimescaleDB.

```sql
SELECT time, value FROM sensor_series('012_temp_example', '2026-12-01', '2026-12-31', '1 hour');
SELECT time, value FROM sensor_series('012_temp_example', now() - INTERVAL '1 day', now(), '1m', fill_gaps => false);
```

- `label`: the label of the sensor. Disabled sensors with the same label, e.g. one, that was replaced, are included.
- `from`, `to`: the time range.
- `bucket_width`: e.g. `'30s'`, `'5m'` or `'1h'`. Below 5 minutes, the raw data is read, below 1 hour the 5-minute
  rollup `sensor_data_5m`, else the hourly rollup `sensor_data_1h`, so that long ranges are read quickly.
- `fill_gaps`: `true` (the default) returns every bucket of the range. An empty bucket gets the value before it.
  `false` returns only the buckets with values.

### For people using Grafana
Grafana's macros fill in the range and the bucket width of the panel:

```sql
SELECT time, value
FROM sensor_series('011_humidity', $__timeFrom(), $__timeTo(), '$__interval', fill_gaps => false)
```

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
production database from [`tests/schema.sql`](tests/schema.sql). The CI sets `KRAKEN_TEST_POSTGRES_REQUIRED=1`, so that
these tests fail instead of being skipped, if the database is missing. `pytest -m "not postgres"` leaves them out.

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
