-- The schema of the production database before the migrations, which was created by hand. The baseline migration
-- adopts such a database unchanged, see tests/test_baseline_migration.py.
-- It is the output of `pg_dump --schema-only` without the settings of the session and without the objects, that
-- TimescaleDB creates itself (the trigger ts_insert_blocker and the index sensor_data_time_idx).
-- tests/conftest.py applies it to an empty database with the timescaledb extension (fixture postgres_legacy_schema).

CREATE TABLE sensor_data (
    "time" timestamp with time zone DEFAULT now() NOT NULL,
    sensor_id integer NOT NULL,
    value double precision NOT NULL
);

CREATE TABLE sensors (
    id integer NOT NULL,
    label text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    sensor_sid integer DEFAULT 0 NOT NULL,
    uuid uuid
);

CREATE SEQUENCE sensors_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE sensors_id_seq OWNED BY sensors.id;

ALTER TABLE ONLY sensors ALTER COLUMN id SET DEFAULT nextval('sensors_id_seq'::regclass);

ALTER TABLE ONLY sensors
    ADD CONSTRAINT sensors_pkey PRIMARY KEY (id);

CREATE UNIQUE INDEX idx_sensor_uuid ON sensors USING btree (uuid, sensor_sid) WHERE (enabled IS TRUE);

CREATE UNIQUE INDEX idx_sensorid_time ON sensor_data USING btree (sensor_id, "time");

ALTER TABLE ONLY sensor_data
    ADD CONSTRAINT sensor_data_sensor_id_fkey FOREIGN KEY (sensor_id) REFERENCES sensors(id);

-- In production, sensor_data is a hypertable partitioned by "time" into chunks of 30 days, without a compression or
-- retention policy. This also creates the index sensor_data_time_idx on ("time" DESC) and the trigger
-- ts_insert_blocker.
SELECT create_hypertable('sensor_data', 'time', chunk_time_interval => INTERVAL '30 days');
