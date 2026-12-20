#!/usr/bin/env bash
# Start PostgreSQL with TimescaleDB in Docker for the tests that need a real database, and print its URI. The CI
# workflows use it as well.
#
#   export KRAKEN_TEST_POSTGRES_URI="$(scripts/start-test-timescaledb.sh)"
#   pytest
#   docker rm -f kraken-test-timescaledb
#
# The data is kept in memory (tmpfs) and lost, when the container is removed. Set KRAKEN_TEST_POSTGRES_PORT to use
# another port than 5432 on the loopback interface.
set -euo pipefail

# The image is in tests/timescaledb/Dockerfile, so that Dependabot keeps it up to date
DOCKERFILE_DIR="$(dirname "$0")/../tests/timescaledb"
IMAGE="kraken-test-timescaledb"
CONTAINER="kraken-test-timescaledb"
PORT="${KRAKEN_TEST_POSTGRES_PORT:-5432}"
# A fixed password of the test database: it only accepts connections on the loopback interface and holds no data
PASSWORD="kraken-test"
TIMEOUT=60 # in s

docker build --quiet --tag "${IMAGE}" "${DOCKERFILE_DIR}" > /dev/null

# Start from a fresh database. The name belongs to this script.
docker rm --force "${CONTAINER}" > /dev/null 2>&1 || true

# PostgreSQL listens on 5432 inside of the container. The data directory of the image is PGDATA.
docker run --detach --name "${CONTAINER}" \
    --publish "127.0.0.1:${PORT}:5432" \
    --env POSTGRES_PASSWORD="${PASSWORD}" \
    --env TIMESCALEDB_TELEMETRY=off \
    --tmpfs /var/lib/postgresql/data \
    "${IMAGE}" > /dev/null

psql() {
    # Over TCP, like the tests: the entrypoint of the image runs a temporary server, that only listens on the Unix
    # socket, while it initializes the database. The server is ready, when it accepts connections over TCP.
    docker exec --env PGPASSWORD="${PASSWORD}" "${CONTAINER}" \
        psql --host=127.0.0.1 --username=postgres --dbname=postgres --no-align --tuples-only --command="$1"
}

deadline=$((SECONDS + TIMEOUT))
until psql "SELECT 1" > /dev/null 2>&1; do
    if [ "$(docker inspect --format '{{.State.Running}}' "${CONTAINER}")" != "true" ]; then
        echo "PostgreSQL exited:" >&2
        docker logs "${CONTAINER}" >&2
        exit 1
    fi
    if [ "${SECONDS}" -ge "${deadline}" ]; then
        echo "PostgreSQL did not accept connections within ${TIMEOUT} s:" >&2
        docker logs "${CONTAINER}" >&2
        exit 1
    fi
    sleep 1
done

timescaledb_version="$(psql "SELECT default_version FROM pg_available_extensions WHERE name = 'timescaledb'")"
echo "$(psql "SHOW server_version") with TimescaleDB ${timescaledb_version} is running." >&2
echo "postgresql://postgres:${PASSWORD}@127.0.0.1:${PORT}/postgres"
