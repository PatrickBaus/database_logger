# The PostgreSQL with TimescaleDB, that the tests needing a real database run against, locally and in CI.
# scripts/start-test-timescaledb.sh builds and starts it. Dependabot keeps the image up to date (.github/dependabot.yml).
# The major version of PostgreSQL is the one of the production database (PostgreSQL 17 with TimescaleDB).
FROM timescale/timescaledb:2.32.3-pg17@sha256:5e9d87b4a007faff6d15c1c9cef8dfecdb7a178a5dcc5cc01aac942504c97764
