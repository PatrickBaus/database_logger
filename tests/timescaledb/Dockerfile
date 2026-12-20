# The PostgreSQL with TimescaleDB, that the tests needing a real database run against, locally and in CI.
# scripts/start-test-timescaledb.sh builds and starts it. Dependabot keeps the image up to date (.github/dependabot.yml).
# The major version of PostgreSQL is the one of the production database (PostgreSQL 17 with TimescaleDB).
FROM timescale/timescaledb:2.32.2-pg17@sha256:844aeb5302947ea03687b2d36e385632095b1aaf5c13ecea5380b25856ea33bc
