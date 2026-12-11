-- Job 2: Kafka -> Flink SQL -> Paimon (with Iceberg metadata) on MinIO.
-- This fragment declares the Kafka source tables and the Paimon sink tables.
-- The business logic is in 10_views.sql; 20_insert.sql wires views to sinks.
-- ${VARS} are substituted from the environment by docker/flink/run-sql.sh.

SET 'pipeline.name' = 'streamhouse-processing';
SET 'execution.checkpointing.interval' = '10s';
SET 'table.local-time-zone' = 'UTC';
-- Paimon merges by primary key itself and refuses Flink's sink materializer.
-- The joins below run at parallelism 1, which keeps each key's -U/+U pair in order.
SET 'table.exec.sink.upsert-materialize' = 'NONE';

-- ---------------------------------------------------------------- Kafka sources

CREATE TEMPORARY TABLE flights (
    flight_id   STRING,
    flight_no   STRING,
    origin      STRING,
    destination STRING,
    sched_dep   TIMESTAMP_LTZ(3),
    sched_arr   TIMESTAMP_LTZ(3),
    est_dep     TIMESTAMP_LTZ(3),
    est_arr     TIMESTAMP_LTZ(3),
    status      STRING,
    gate        STRING,
    updated_at  TIMESTAMP_LTZ(3),
    PRIMARY KEY (flight_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'ops.flights',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'streamhouse-processing',
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TEMPORARY TABLE bookings (
    booking_id     STRING,
    passenger_id   STRING,
    passenger_name STRING,
    loyalty_tier   STRING,
    created_at     TIMESTAMP_LTZ(3),
    PRIMARY KEY (booking_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'ops.bookings',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'streamhouse-processing',
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TEMPORARY TABLE booking_segments (
    booking_id STRING,
    segment_no INT,
    flight_id  STRING,
    PRIMARY KEY (booking_id, segment_no) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'ops.booking_segments',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'streamhouse-processing',
    'key.format' = 'json', 'value.format' = 'json'
);

-- Latest weather observation per airport, already classified by the poller.
CREATE TEMPORARY TABLE weather (
    iata            STRING,
    icao            STRING,
    obs_time        TIMESTAMP_LTZ(3),
    visibility_m    INT,
    wind_kt         INT,
    gust_kt         INT,
    ceiling_ft      INT,
    wx              STRING,
    flight_category STRING,
    weather_risk    STRING,   -- NONE | MODERATE | SEVERE
    hazards         STRING,   -- comma separated codes, e.g. THUNDERSTORM,LOW_VISIBILITY
    raw_metar       STRING,
    source          STRING,   -- live | replay
    PRIMARY KEY (iata) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'weather.observations',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'streamhouse-processing',
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- ---------------------------------------------------------------- Paimon sinks

CREATE CATALOG paimon WITH (
    'type' = 'paimon',
    'warehouse' = 's3://warehouse/paimon',
    's3.endpoint' = 'http://minio:9000',
    's3.access-key' = '${MINIO_ROOT_USER}',
    's3.secret-key' = '${MINIO_ROOT_PASSWORD}',
    's3.path.style.access' = 'true'
);

CREATE DATABASE IF NOT EXISTS paimon.streamhouse;

-- Every table publishes Iceberg metadata next to the Paimon table directory
-- (<table>/metadata), so a path-based Iceberg reader can open it. Primary key
-- tables only expose fully compacted files to Iceberg readers, hence
-- full-compaction.delta-commits: compact on every commit (fine at this scale).
CREATE TABLE IF NOT EXISTS paimon.streamhouse.weather_latest (
    iata            STRING,
    icao            STRING,
    obs_time        TIMESTAMP_LTZ(3),
    visibility_m    INT,
    wind_kt         INT,
    gust_kt         INT,
    ceiling_ft      INT,
    wx              STRING,
    flight_category STRING,
    weather_risk    STRING,
    hazards         STRING,
    raw_metar       STRING,
    source          STRING,
    PRIMARY KEY (iata) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'metadata.iceberg.storage' = 'table-location',
    'full-compaction.delta-commits' = '1'
);

CREATE TABLE IF NOT EXISTS paimon.streamhouse.flight_state (
    flight_id        STRING,
    flight_no        STRING,
    origin           STRING,
    destination      STRING,
    sched_dep        TIMESTAMP_LTZ(3),
    sched_arr        TIMESTAMP_LTZ(3),
    est_dep          TIMESTAMP_LTZ(3),
    est_arr          TIMESTAMP_LTZ(3),
    status           STRING,
    gate             STRING,
    dep_delay_min    INT,
    origin_wx_risk   STRING,
    origin_hazards   STRING,
    dest_wx_risk     STRING,
    dest_hazards     STRING,
    weather_score    INT,      -- 0 none, 1 moderate, 2 severe, for the airports that still matter to this flight
    updated_at       TIMESTAMP_LTZ(3),
    PRIMARY KEY (flight_id) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'metadata.iceberg.storage' = 'table-location',
    'full-compaction.delta-commits' = '1'
);

CREATE TABLE IF NOT EXISTS paimon.streamhouse.connection_risk (
    connection_id            STRING,
    booking_id               STRING,
    passenger_id             STRING,
    passenger_name           STRING,
    loyalty_tier             STRING,
    connection_airport       STRING,
    inbound_flight_id        STRING,
    inbound_flight_no        STRING,
    inbound_status           STRING,
    inbound_est_arr          TIMESTAMP_LTZ(3),
    outbound_flight_id       STRING,
    outbound_flight_no       STRING,
    outbound_status          STRING,
    outbound_est_dep         TIMESTAMP_LTZ(3),
    scheduled_connection_min INT,
    expected_connection_min  INT,
    weather_score            INT,
    risk_level               STRING,   -- HIGH | MEDIUM | LOW | CLOSED
    risk_reasons             STRING,
    PRIMARY KEY (connection_id) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'metadata.iceberg.storage' = 'table-location',
    'full-compaction.delta-commits' = '1'
);

CREATE TABLE IF NOT EXISTS paimon.streamhouse.flight_impact (
    flight_id          STRING,
    pax_booked         BIGINT,
    connections_high   BIGINT,
    connections_medium BIGINT,
    PRIMARY KEY (flight_id) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'metadata.iceberg.storage' = 'table-location',
    'full-compaction.delta-commits' = '1'
);
