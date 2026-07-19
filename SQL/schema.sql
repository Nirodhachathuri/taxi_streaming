-- =============================================================================
-- Taxi Streaming Platform - Schema (recreated to match taxi_producer.py's
-- actual event shape)
--
-- Key correction vs. the original schema this consumer was targeting:
--   - pickup_location / dropoff_location are INTEGER zone IDs (PULocationID /
--     DOLocationID from the NYC TLC data), NOT nested lat/long objects.
--   - There is no driver_id in the source data / producer payload, so it is
--     dropped rather than faked.
--   - dropoff_datetime and total_amount ARE sent by the producer, so they now
--     have columns (previously silently discarded by the consumer).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS taxi_stream;

-- -----------------------------------------------------------------------------
-- Raw events - one row per ride, as received from the "taxi-trips-stream" topic.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS taxi_stream.raw_taxi_events (
    ride_id            UUID          NOT NULL,
    pickup_datetime     TIMESTAMPTZ   NOT NULL,
    dropoff_datetime    TIMESTAMPTZ,
    passenger_count     SMALLINT,
    trip_distance       DOUBLE PRECISION,
    fare_amount         NUMERIC(10, 2),
    total_amount        NUMERIC(10, 2),
    payment_type        SMALLINT,
    pickup_location     INTEGER,      -- PULocationID (taxi zone id)
    dropoff_location    INTEGER,      -- DOLocationID (taxi zone id)
    ingested_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (ride_id)
);

CREATE INDEX IF NOT EXISTS idx_raw_taxi_events_pickup_datetime
    ON taxi_stream.raw_taxi_events (pickup_datetime DESC);

CREATE INDEX IF NOT EXISTS idx_raw_taxi_events_pickup_location
    ON taxi_stream.raw_taxi_events (pickup_location);

-- -----------------------------------------------------------------------------
-- Sliding-window aggregation - the original consumer only kept two Python
-- globals (total_trips / total_revenue) in memory, which is not a sliding
-- window and is lost on every restart. This table gives the corrected
-- consumer (below) somewhere durable to upsert its 5-minute rolling window.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS taxi_stream.window_metrics (
    window_start    TIMESTAMPTZ    NOT NULL,
    window_end      TIMESTAMPTZ    NOT NULL,
    total_trips     INTEGER        NOT NULL,
    total_revenue   NUMERIC(12, 2) NOT NULL,   -- sum of total_amount
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start)
);