-- Sink 2 of 3: Paimon tables whose Iceberg metadata is published to Apache Polaris.
-- FWS_SINK=paimon-polaris (compose profile `polaris`). UNVERIFIED in this project: the
-- configuration follows juniorverli/paimon-iceberg-bench, whose smoke run had Polaris accept
-- Paimon's Iceberg commits (Paimon 2.1.1, Flink 2.2.2, RustFS 1.0.7, Polaris 1.9.1).
-- Paimon still writes and owns the data (warehouse s3://warehouse/paimon); each commit also
-- registers the Iceberg metadata in the Polaris catalog `fws_paimon`, whose base location is
-- s3://warehouse/paimon/iceberg (docker/polaris/bootstrap.sh creates it). Readers go through
-- Polaris and read table `streamhouse.<table>`.

CREATE CATALOG lake WITH (
    'type' = 'paimon',
    'warehouse' = 's3://warehouse/paimon',
    's3.endpoint' = '${S3_ENDPOINT}',
    's3.access-key' = '${S3_ACCESS_KEY}',
    's3.secret-key' = '${S3_SECRET_KEY}',
    's3.path.style.access' = 'true'
);

CREATE DATABASE IF NOT EXISTS lake.streamhouse;

CREATE TABLE IF NOT EXISTS lake.streamhouse.weather_latest (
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
    'full-compaction.delta-commits' = '1',
    'metadata.iceberg.storage' = 'rest-catalog',
    'metadata.iceberg.rest.uri' = 'http://polaris:8181/api/catalog',
    'metadata.iceberg.rest.warehouse' = 'fws_paimon',
    'metadata.iceberg.rest.credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
    'metadata.iceberg.rest.scope' = 'PRINCIPAL_ROLE:ALL'
);

CREATE TABLE IF NOT EXISTS lake.streamhouse.forecast_latest (
    iata         STRING,
    icao         STRING,
    issue_time   TIMESTAMP_LTZ(3),
    valid_from   TIMESTAMP_LTZ(3),
    valid_to     TIMESTAMP_LTZ(3),
    max_risk     STRING,   -- worst period risk over the TAF's validity window
    max_hazards  STRING,
    raw_taf      STRING,
    source       STRING,
    PRIMARY KEY (iata) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'full-compaction.delta-commits' = '1',
    'metadata.iceberg.storage' = 'rest-catalog',
    'metadata.iceberg.rest.uri' = 'http://polaris:8181/api/catalog',
    'metadata.iceberg.rest.warehouse' = 'fws_paimon',
    'metadata.iceberg.rest.credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
    'metadata.iceberg.rest.scope' = 'PRINCIPAL_ROLE:ALL'
);

CREATE TABLE IF NOT EXISTS lake.streamhouse.flight_state (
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
    origin_fc_risk   STRING,   -- forecast around departure: NONE | MODERATE | SEVERE | UNKNOWN
    origin_fc_hazards STRING,
    dest_fc_risk     STRING,   -- forecast around arrival
    dest_fc_hazards  STRING,
    forecast_score   INT,      -- same scale as weather_score, from the TAF periods
    updated_at       TIMESTAMP_LTZ(3),
    PRIMARY KEY (flight_id) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'full-compaction.delta-commits' = '1',
    'metadata.iceberg.storage' = 'rest-catalog',
    'metadata.iceberg.rest.uri' = 'http://polaris:8181/api/catalog',
    'metadata.iceberg.rest.warehouse' = 'fws_paimon',
    'metadata.iceberg.rest.credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
    'metadata.iceberg.rest.scope' = 'PRINCIPAL_ROLE:ALL'
);

CREATE TABLE IF NOT EXISTS lake.streamhouse.connection_risk (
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
    forecast_score           INT,
    risk_level               STRING,   -- HIGH | MEDIUM | LOW | CLOSED
    risk_reasons             STRING,
    PRIMARY KEY (connection_id) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'full-compaction.delta-commits' = '1',
    'metadata.iceberg.storage' = 'rest-catalog',
    'metadata.iceberg.rest.uri' = 'http://polaris:8181/api/catalog',
    'metadata.iceberg.rest.warehouse' = 'fws_paimon',
    'metadata.iceberg.rest.credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
    'metadata.iceberg.rest.scope' = 'PRINCIPAL_ROLE:ALL'
);

CREATE TABLE IF NOT EXISTS lake.streamhouse.flight_impact (
    flight_id          STRING,
    pax_booked         BIGINT,
    connections_high   BIGINT,
    connections_medium BIGINT,
    PRIMARY KEY (flight_id) NOT ENFORCED
) WITH (
    'bucket' = '1', 'file.format' = 'parquet',
    'full-compaction.delta-commits' = '1',
    'metadata.iceberg.storage' = 'rest-catalog',
    'metadata.iceberg.rest.uri' = 'http://polaris:8181/api/catalog',
    'metadata.iceberg.rest.warehouse' = 'fws_paimon',
    'metadata.iceberg.rest.credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
    'metadata.iceberg.rest.scope' = 'PRINCIPAL_ROLE:ALL'
);
