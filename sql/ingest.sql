-- Job 1: operational database -> Kafka.
-- Flink CDC (Postgres connector, Debezium embedded) reads a consistent snapshot and then
-- the WAL, and writes each table to a compacted Kafka topic keyed by primary key.
-- ${VARS} are substituted from the environment by docker/flink/run-sql.sh.

SET 'pipeline.name' = 'streamhouse-ingest-cdc';
SET 'execution.checkpointing.interval' = '10s';
SET 'table.local-time-zone' = 'UTC';

-- ---------------------------------------------------------------- sources (Postgres)

CREATE TEMPORARY TABLE pg_flights (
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
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres', 'port' = '5432',
    'username' = '${POSTGRES_USER}', 'password' = '${POSTGRES_PASSWORD}',
    'database-name' = 'ops', 'schema-name' = 'public', 'table-name' = 'flights',
    'slot.name' = 'streamhouse_flights', 'decoding.plugin.name' = 'pgoutput',
    -- a distinct name per source: Debezium registers JMX metrics under it, and sources
    -- sharing one name stall for ~60s retrying the registration
    'debezium.database.server.name' = 'sh_flights'
);

CREATE TEMPORARY TABLE pg_bookings (
    booking_id     STRING,
    passenger_id   STRING,
    passenger_name STRING,
    loyalty_tier   STRING,
    created_at     TIMESTAMP_LTZ(3),
    PRIMARY KEY (booking_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres', 'port' = '5432',
    'username' = '${POSTGRES_USER}', 'password' = '${POSTGRES_PASSWORD}',
    'database-name' = 'ops', 'schema-name' = 'public', 'table-name' = 'bookings',
    'slot.name' = 'streamhouse_bookings', 'decoding.plugin.name' = 'pgoutput',
    -- a distinct name per source: Debezium registers JMX metrics under it, and sources
    -- sharing one name stall for ~60s retrying the registration
    'debezium.database.server.name' = 'sh_bookings'
);

CREATE TEMPORARY TABLE pg_booking_segments (
    booking_id STRING,
    segment_no INT,
    flight_id  STRING,
    PRIMARY KEY (booking_id, segment_no) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres', 'port' = '5432',
    'username' = '${POSTGRES_USER}', 'password' = '${POSTGRES_PASSWORD}',
    'database-name' = 'ops', 'schema-name' = 'public', 'table-name' = 'booking_segments',
    'slot.name' = 'streamhouse_booking_segments', 'decoding.plugin.name' = 'pgoutput',
    -- a distinct name per source: Debezium registers JMX metrics under it, and sources
    -- sharing one name stall for ~60s retrying the registration
    'debezium.database.server.name' = 'sh_booking_segments'
);

-- ---------------------------------------------------------------- sinks (Kafka, compacted topics)

CREATE TEMPORARY TABLE kafka_flights (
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
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TEMPORARY TABLE kafka_bookings (
    booking_id     STRING,
    passenger_id   STRING,
    passenger_name STRING,
    loyalty_tier   STRING,
    created_at     TIMESTAMP_LTZ(3),
    PRIMARY KEY (booking_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'ops.bookings',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json', 'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TEMPORARY TABLE kafka_booking_segments (
    booking_id STRING,
    segment_no INT,
    flight_id  STRING,
    PRIMARY KEY (booking_id, segment_no) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'ops.booking_segments',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json', 'value.format' = 'json'
);

EXECUTE STATEMENT SET
BEGIN
    INSERT INTO kafka_flights          SELECT * FROM pg_flights;
    INSERT INTO kafka_bookings         SELECT * FROM pg_bookings;
    INSERT INTO kafka_booking_segments SELECT * FROM pg_booking_segments;
END;
