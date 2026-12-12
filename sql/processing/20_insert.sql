-- Wires the views to the lakehouse tables (catalog `lake`, defined by the chosen sinks/*.sql).
-- One job, one statement set. Identical for every sink.
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO lake.streamhouse.weather_latest
    SELECT iata, icao, obs_time, visibility_m, wind_kt, gust_kt, ceiling_ft, wx,
           flight_category, weather_risk, hazards, raw_metar, source
    FROM weather;

    INSERT INTO lake.streamhouse.forecast_latest
    SELECT iata, icao, issue_time, valid_from, valid_to, max_risk, max_hazards, raw_taf, source
    FROM forecast;

    INSERT INTO lake.streamhouse.flight_state
    SELECT flight_id, flight_no, origin, destination, sched_dep, sched_arr, est_dep, est_arr,
           status, gate, dep_delay_min, origin_wx_risk, origin_hazards, dest_wx_risk,
           dest_hazards, weather_score, origin_fc_risk, origin_fc_hazards, dest_fc_risk,
           dest_fc_hazards, forecast_score, updated_at
    FROM flight_state_v;

    INSERT INTO lake.streamhouse.connection_risk
    SELECT connection_id, booking_id, passenger_id, passenger_name, loyalty_tier,
           connection_airport, inbound_flight_id, inbound_flight_no, inbound_status,
           inbound_est_arr, outbound_flight_id, outbound_flight_no, outbound_status,
           outbound_est_dep, scheduled_connection_min, expected_connection_min,
           weather_score, forecast_score, risk_level, risk_reasons
    FROM connection_risk_v;

    INSERT INTO lake.streamhouse.flight_impact
    SELECT flight_id, pax_booked, connections_high, connections_medium
    FROM flight_impact_v;
END;
