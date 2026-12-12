-- Operational database for the fictional airline "Streamhouse Air" (IATA code SH).
-- Everything is stored in UTC. The simulator is the only writer.

CREATE TABLE airports (
    iata  char(3) PRIMARY KEY,
    icao  char(4) NOT NULL UNIQUE,
    name  text    NOT NULL,
    city  text    NOT NULL
);

CREATE TABLE flights (
    flight_id  text PRIMARY KEY,                 -- flight number + service date, e.g. SH101-20261211
    flight_no  text NOT NULL,
    origin     char(3) NOT NULL REFERENCES airports (iata),
    destination char(3) NOT NULL REFERENCES airports (iata),
    sched_dep  timestamptz NOT NULL,
    sched_arr  timestamptz NOT NULL,
    est_dep    timestamptz NOT NULL,             -- current estimate; moves when the flight is delayed
    est_arr    timestamptz NOT NULL,
    status     text NOT NULL CHECK (status IN
               ('SCHEDULED', 'DELAYED', 'BOARDING', 'DEPARTED', 'ARRIVED', 'CANCELLED')),
    gate       text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (origin <> destination)
);

-- One booking = one passenger travelling on one itinerary.
CREATE TABLE bookings (
    booking_id     text PRIMARY KEY,
    passenger_id   text NOT NULL,
    passenger_name text NOT NULL,
    loyalty_tier   text NOT NULL DEFAULT 'NONE' CHECK (loyalty_tier IN ('NONE', 'SILVER', 'GOLD')),
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- The itinerary: ordered flight legs of a booking. A connection exists wherever
-- two segments with consecutive segment_no meet.
CREATE TABLE booking_segments (
    booking_id text NOT NULL REFERENCES bookings (booking_id) ON DELETE CASCADE,
    segment_no int  NOT NULL CHECK (segment_no >= 1),
    flight_id  text NOT NULL REFERENCES flights (flight_id),
    PRIMARY KEY (booking_id, segment_no)
);
CREATE INDEX booking_segments_flight_idx ON booking_segments (flight_id);

-- Debezium/Flink CDC needs the full old row to emit proper update/delete events.
ALTER TABLE flights          REPLICA IDENTITY FULL;
ALTER TABLE bookings         REPLICA IDENTITY FULL;
ALTER TABLE booking_segments REPLICA IDENTITY FULL;

INSERT INTO airports (iata, icao, name, city) VALUES
    ('LHR', 'EGLL', 'London Heathrow',        'London'),
    ('AMS', 'EHAM', 'Amsterdam Schiphol',     'Amsterdam'),
    ('FRA', 'EDDF', 'Frankfurt am Main',      'Frankfurt'),
    ('CDG', 'LFPG', 'Paris Charles de Gaulle', 'Paris'),
    ('MAD', 'LEMD', 'Madrid Barajas',         'Madrid'),
    ('ZRH', 'LSZH', 'Zurich',                 'Zurich'),
    ('CPH', 'EKCH', 'Copenhagen Kastrup',     'Copenhagen'),
    ('FCO', 'LIRF', 'Rome Fiumicino',         'Rome');
