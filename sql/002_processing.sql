CREATE TABLE processed_events (
    identity text PRIMARY KEY,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL
);

CREATE TABLE entity_watermarks (
    zone_id integer PRIMARY KEY,
    max_second bigint NOT NULL
);

CREATE TABLE window_aggregates (
    zone_id integer NOT NULL,
    window_start bigint NOT NULL,
    trip_count bigint NOT NULL CHECK (trip_count > 0),
    fare_sum_cents numeric NOT NULL,
    average_fare_cents numeric GENERATED ALWAYS AS (fare_sum_cents / trip_count) STORED,
    PRIMARY KEY (zone_id, window_start)
);

CREATE TABLE dead_letter_events (
    identity text PRIMARY KEY REFERENCES processed_events,
    payload bytea NOT NULL,
    reason text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL
);

CREATE TABLE late_events (
    identity text PRIMARY KEY REFERENCES processed_events,
    zone_id integer NOT NULL,
    window_start bigint NOT NULL,
    watermark bigint NOT NULL,
    payload bytea NOT NULL
);
