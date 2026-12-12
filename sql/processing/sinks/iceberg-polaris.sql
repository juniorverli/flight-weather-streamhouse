-- Sink 3 of 3: native Apache Iceberg tables through the Polaris REST catalog.
-- FWS_SINK=iceberg-polaris (compose profile `polaris`). UNVERIFIED in this project; the catalog
-- options follow juniorverli/paimon-iceberg-bench. Flink writes Iceberg v2 with upsert
-- semantics (equality deletes) keyed on the primary key; data and metadata live under the
-- Polaris catalog `fws_iceberg`, base location s3://warehouse/iceberg. Commits happen on each
-- checkpoint (10 s), like the Paimon sinks. Readers go through Polaris and read table
-- `streamhouse.<table>`.

CREATE CATALOG lake WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = 'http://polaris:8181/api/catalog',
    'warehouse' = 'fws_iceberg',
    'credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
    'scope' = 'PRINCIPAL_ROLE:ALL',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint' = '${S3_ENDPOINT}',
    's3.path-style-access' = 'true',
    's3.access-key-id' = '${S3_ACCESS_KEY}',
    's3.secret-access-key' = '${S3_SECRET_KEY}',
    'client.region' = 'us-east-1'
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
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.upsert.enabled' = 'true'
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
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.upsert.enabled' = 'true'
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
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.upsert.enabled' = 'true'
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
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.upsert.enabled' = 'true'
);

CREATE TABLE IF NOT EXISTS lake.streamhouse.flight_impact (
    flight_id          STRING,
    pax_booked         BIGINT,
    connections_high   BIGINT,
    connections_medium BIGINT,
    PRIMARY KEY (flight_id) NOT ENFORCED
) WITH (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.upsert.enabled' = 'true'
);
