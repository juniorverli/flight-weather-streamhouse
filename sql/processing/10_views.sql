-- Business logic. This file only reads the tables `flights`, `bookings`,
-- `booking_segments` and `weather`, so tests can run it unchanged over fixture data
-- (see tests/flink_sql/).
--
-- Weather score: 0 = none/unknown, 1 = MODERATE, 2 = SEVERE (classified by the poller).
-- Connection risk levels:
--   CLOSED  outbound flight has already departed (nothing left to act on)
--   HIGH    a leg is cancelled, or expected connection < 45 min,
--           or SEVERE weather around either flight and expected connection < 90 min
--   MEDIUM  expected connection < 75 min, or SEVERE weather, or MODERATE weather and < 90 min
--   LOW     everything else

-- (a) + (b): current state of every flight, joined with the latest weather at both ends.
CREATE TEMPORARY VIEW flight_state_v AS
SELECT
    f.flight_id,
    f.flight_no,
    f.origin,
    f.destination,
    f.sched_dep,
    f.sched_arr,
    f.est_dep,
    f.est_arr,
    f.status,
    f.gate,
    CAST(TIMESTAMPDIFF(MINUTE, f.sched_dep, f.est_dep) AS INT) AS dep_delay_min,
    COALESCE(wo.weather_risk, 'UNKNOWN') AS origin_wx_risk,
    wo.hazards                           AS origin_hazards,
    COALESCE(wd.weather_risk, 'UNKNOWN') AS dest_wx_risk,
    wd.hazards                           AS dest_hazards,
    -- Origin weather only matters until the flight has left; destination weather until it has landed.
    CASE
        WHEN f.status IN ('ARRIVED', 'CANCELLED') THEN 0
        ELSE GREATEST(
            CASE WHEN f.status = 'DEPARTED' THEN 0
                 WHEN wo.weather_risk = 'SEVERE' THEN 2
                 WHEN wo.weather_risk = 'MODERATE' THEN 1
                 ELSE 0 END,
            CASE WHEN wd.weather_risk = 'SEVERE' THEN 2
                 WHEN wd.weather_risk = 'MODERATE' THEN 1
                 ELSE 0 END)
    END AS weather_score,
    f.updated_at
FROM flights AS f
LEFT JOIN weather AS wo ON f.origin = wo.iata
LEFT JOIN weather AS wd ON f.destination = wd.iata;

-- (c) step 1: every pair of consecutive segments of a booking is one connection.
CREATE TEMPORARY VIEW connection_v AS
SELECT
    CONCAT(a.booking_id, '-', CAST(a.segment_no AS STRING)) AS connection_id,
    a.booking_id,
    bk.passenger_id,
    bk.passenger_name,
    bk.loyalty_tier,
    fa.destination AS connection_airport,
    fa.flight_id   AS inbound_flight_id,
    fa.flight_no   AS inbound_flight_no,
    fa.status      AS inbound_status,
    fa.est_arr     AS inbound_est_arr,
    fb.flight_id   AS outbound_flight_id,
    fb.flight_no   AS outbound_flight_no,
    fb.status      AS outbound_status,
    fb.est_dep     AS outbound_est_dep,
    CAST(TIMESTAMPDIFF(MINUTE, fa.sched_arr, fb.sched_dep) AS INT) AS scheduled_connection_min,
    CAST(TIMESTAMPDIFF(MINUTE, fa.est_arr, fb.est_dep) AS INT)     AS expected_connection_min,
    GREATEST(fa.weather_score, fb.weather_score)                   AS weather_score
FROM booking_segments AS a
JOIN booking_segments AS b
  ON a.booking_id = b.booking_id AND b.segment_no = a.segment_no + 1
JOIN bookings AS bk ON bk.booking_id = a.booking_id
JOIN flight_state_v AS fa ON fa.flight_id = a.flight_id
JOIN flight_state_v AS fb ON fb.flight_id = b.flight_id;

-- (c) step 2: the risk rules.
CREATE TEMPORARY VIEW connection_risk_v AS
SELECT
    c.connection_id,
    c.booking_id,
    c.passenger_id,
    c.passenger_name,
    c.loyalty_tier,
    c.connection_airport,
    c.inbound_flight_id,
    c.inbound_flight_no,
    c.inbound_status,
    c.inbound_est_arr,
    c.outbound_flight_id,
    c.outbound_flight_no,
    c.outbound_status,
    c.outbound_est_dep,
    c.scheduled_connection_min,
    c.expected_connection_min,
    c.weather_score,
    CASE
        WHEN c.outbound_status IN ('DEPARTED', 'ARRIVED') THEN 'CLOSED'
        WHEN c.inbound_status = 'CANCELLED' OR c.outbound_status = 'CANCELLED' THEN 'HIGH'
        WHEN c.expected_connection_min < 45 THEN 'HIGH'
        WHEN c.weather_score = 2 AND c.expected_connection_min < 90 THEN 'HIGH'
        WHEN c.expected_connection_min < 75 THEN 'MEDIUM'
        WHEN c.weather_score = 2 THEN 'MEDIUM'
        WHEN c.weather_score = 1 AND c.expected_connection_min < 90 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS risk_level,
    CASE
        WHEN c.outbound_status IN ('DEPARTED', 'ARRIVED') THEN 'OUTBOUND_ALREADY_DEPARTED'
        ELSE CONCAT_WS(',',
            CASE WHEN c.inbound_status = 'CANCELLED' THEN 'INBOUND_CANCELLED' END,
            CASE WHEN c.outbound_status = 'CANCELLED' THEN 'OUTBOUND_CANCELLED' END,
            CASE WHEN c.expected_connection_min < 0 THEN 'CONNECTION_MISSED'
                 WHEN c.expected_connection_min < 45 THEN 'BELOW_MIN_CONNECT_TIME'
                 WHEN c.expected_connection_min < 75 THEN 'TIGHT_CONNECTION' END,
            CASE WHEN c.weather_score = 2 THEN 'SEVERE_WEATHER'
                 WHEN c.weather_score = 1 THEN 'MODERATE_WEATHER' END)
    END AS risk_reasons
FROM connection_v AS c;

-- (d) one row per (flight, seat) and per (flight, connection touching it), counted per flight.
CREATE TEMPORARY VIEW impact_events_v AS
SELECT flight_id, CAST('SEAT' AS STRING) AS kind, CAST(NULL AS STRING) AS risk_level
FROM booking_segments
UNION ALL
SELECT inbound_flight_id, CAST('CONNECTION' AS STRING), risk_level FROM connection_risk_v
UNION ALL
SELECT outbound_flight_id, CAST('CONNECTION' AS STRING), risk_level FROM connection_risk_v;

CREATE TEMPORARY VIEW flight_impact_v AS
SELECT
    flight_id,
    COUNT(*) FILTER (WHERE kind = 'SEAT')                                  AS pax_booked,
    COUNT(*) FILTER (WHERE kind = 'CONNECTION' AND risk_level = 'HIGH')    AS connections_high,
    COUNT(*) FILTER (WHERE kind = 'CONNECTION' AND risk_level = 'MEDIUM')  AS connections_medium
FROM impact_events_v
GROUP BY flight_id;
