CREATE SCHEMA IF NOT EXISTS gtfs_history;

CREATE TABLE IF NOT EXISTS gtfs_history.trip_executions (
    service_date            DATE NOT NULL,
    feed_id                 SMALLINT NOT NULL,
    trip_id                 TEXT NOT NULL,
    start_time_sec          INTEGER,

    -- Static snapshot (preserved even when gtfs_static rotates daily)
    route_id                TEXT,
    route_short_name        TEXT,
    route_type              SMALLINT,
    direction_id            SMALLINT,
    trip_headsign           TEXT,
    block_id                TEXT,
    scheduled_start_at      TIMESTAMPTZ,
    scheduled_end_at        TIMESTAMPTZ,

    -- Realtime state
    schedule_relationship   SMALLINT NOT NULL DEFAULT 0, -- 0:SCHEDULED, 1:ADDED, 3:CANCELED, 6:DUPLICATED
    vehicle_id              TEXT,
    vehicle_label           TEXT,
    vehicle_license_plate   TEXT,
    last_delay_sec          INTEGER,
    last_rt_update_at       TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (service_date, feed_id, trip_id)
) PARTITION BY RANGE (service_date);

CREATE INDEX IF NOT EXISTS idx_trip_exec_vehicle
    ON gtfs_history.trip_executions (feed_id, vehicle_id, service_date DESC)
    WHERE vehicle_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_trip_exec_route
    ON gtfs_history.trip_executions (feed_id, route_id, scheduled_start_at DESC);

CREATE INDEX IF NOT EXISTS idx_trip_exec_block
    ON gtfs_history.trip_executions (feed_id, block_id, service_date DESC)
    WHERE block_id IS NOT NULL;


CREATE TABLE IF NOT EXISTS gtfs_history.stop_time_executions (
    service_date            DATE NOT NULL,
    feed_id                 SMALLINT NOT NULL,
    trip_id                 TEXT NOT NULL,
    stop_sequence           INTEGER NOT NULL,
    stop_id                 TEXT NOT NULL,

    -- Static snapshot
    scheduled_arrival_at    TIMESTAMPTZ,
    scheduled_departure_at  TIMESTAMPTZ,

    -- Realtime latest prediction / observed actual
    actual_arrival_at       TIMESTAMPTZ,
    arrival_delay_sec       INTEGER,
    actual_departure_at     TIMESTAMPTZ,
    departure_delay_sec     INTEGER,
    schedule_relationship   SMALLINT NOT NULL DEFAULT 0, -- 0:SCHEDULED, 1:SKIPPED, 2:NO_DATA
    updated_at              TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (service_date, feed_id, trip_id, stop_sequence)
) PARTITION BY RANGE (service_date);

CREATE INDEX IF NOT EXISTS idx_stop_exec_stop
    ON gtfs_history.stop_time_executions (feed_id, stop_id, scheduled_departure_at DESC);