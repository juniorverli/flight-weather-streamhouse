-- Job 2: Kafka -> Flink SQL -> lakehouse tables on RustFS (S3).
-- This fragment declares the session settings and the Kafka source tables. The lakehouse sink
-- tables (catalog `lake`, database `streamhouse`) are declared by exactly one file in sinks/,
-- chosen with FWS_SINK. The business logic is in 10_views.sql; 20_insert.sql wires views to sinks.
-- ${VARS} are substituted from the environment by docker/flink/run-sql.sh.

SET 'pipeline.name' = 'fws-processing';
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
    'properties.group.id' = 'fws-processing',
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
    'properties.group.id' = 'fws-processing',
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
    'properties.group.id' = 'fws-processing',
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
    'properties.group.id' = 'fws-processing',
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- Latest TAF per airport, with one entry per forecast period (BASE, FM, BECMG, TEMPO, PROB),
-- each already classified by the poller. TEMPO and PROB periods are capped at MODERATE there.
CREATE TEMPORARY TABLE forecast (
    iata         STRING,
    icao         STRING,
    issue_time   TIMESTAMP_LTZ(3),
    valid_from   TIMESTAMP_LTZ(3),
    valid_to     TIMESTAMP_LTZ(3),
    max_risk     STRING,   -- worst period risk over the whole validity window
    max_hazards  STRING,
    raw_taf      STRING,
    source       STRING,   -- live | replay
    periods      ARRAY<ROW<
        valid_from    TIMESTAMP_LTZ(3),
        valid_to      TIMESTAMP_LTZ(3),
        change_type   STRING,
        probability   INT,
        visibility_m  INT,
        wind_kt       INT,
        gust_kt       INT,
        ceiling_ft    INT,
        wx            STRING,
        risk          STRING,
        hazards       STRING>>,
    PRIMARY KEY (iata) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'weather.forecasts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fws-processing',
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- One row per forecast period. 10_views.sql reads this view, so tests can supply it
-- (see tests/flink_sql/) and so can any other source of forecast periods.
CREATE TEMPORARY VIEW forecast_periods AS
SELECT f.iata, p.valid_from, p.valid_to, p.change_type, p.risk, p.hazards
FROM forecast AS f
CROSS JOIN UNNEST(f.periods) AS p (valid_from, valid_to, change_type, probability, visibility_m,
                                   wind_kt, gust_kt, ceiling_ft, wx, risk, hazards);
