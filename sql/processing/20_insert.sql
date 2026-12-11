-- Wires the views to the Paimon tables. One job, one statement set.
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO paimon.streamhouse.weather_latest
    SELECT iata, icao, obs_time, visibility_m, wind_kt, gust_kt, ceiling_ft, wx,
           flight_category, weather_risk, hazards, raw_metar, source
    FROM weather;

    INSERT INTO paimon.streamhouse.flight_state
    SELECT flight_id, flight_no, origin, destination, sched_dep, sched_arr, est_dep, est_arr,
           status, gate, dep_delay_min, origin_wx_risk, origin_hazards, dest_wx_risk,
           dest_hazards, weather_score, updated_at
    FROM flight_state_v;

    INSERT INTO paimon.streamhouse.connection_risk
    SELECT connection_id, booking_id, passenger_id, passenger_name, loyalty_tier,
           connection_airport, inbound_flight_id, inbound_flight_no, inbound_status,
           inbound_est_arr, outbound_flight_id, outbound_flight_no, outbound_status,
           outbound_est_dep, scheduled_connection_min, expected_connection_min,
           weather_score, risk_level, risk_reasons
    FROM connection_risk_v;

    INSERT INTO paimon.streamhouse.flight_impact
    SELECT flight_id, pax_booked, connections_high, connections_medium
    FROM flight_impact_v;
END;
