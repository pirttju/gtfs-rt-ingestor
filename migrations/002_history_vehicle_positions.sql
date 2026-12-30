CREATE TABLE IF NOT EXISTS gtfs_history.vehicle_positions (
    recorded_at             TIMESTAMPTZ NOT NULL,
    feed_id                 SMALLINT NOT NULL,
    vehicle_id              TEXT NOT NULL,

    -- Vehicle descriptors
    vehicle_label           TEXT,
    vehicle_license_plate   TEXT,

    -- Trip linkage
    trip_id                 TEXT,
    service_date            DATE,
    route_id                TEXT,
    direction_id            SMALLINT,

    -- Kinematics & Location
    lat                     DOUBLE PRECISION NOT NULL,
    lon                     DOUBLE PRECISION NOT NULL,
    bearing                 REAL,
    speed_mps               REAL,
    odometer                DOUBLE PRECISION,

    -- Stop progress & Crowding
    current_stop_sequence   INTEGER,
    stop_id                 TEXT,
    current_status          SMALLINT, -- 0:INCOMING_AT, 1:STOPPED_AT, 2:IN_TRANSIT_TO
    congestion_level        SMALLINT,
    occupancy_status        SMALLINT,
    occupancy_percentage    SMALLINT,

    PRIMARY KEY (recorded_at, feed_id, vehicle_id)
) PARTITION BY RANGE (recorded_at);

-- Vehicle trajectory lookup:
CREATE INDEX IF NOT EXISTS idx_vp_vehicle_time
    ON gtfs_history.vehicle_positions (feed_id, vehicle_id, recorded_at DESC);

-- Trip GPS track lookup:
CREATE INDEX IF NOT EXISTS idx_vp_trip_time
    ON gtfs_history.vehicle_positions (feed_id, service_date, trip_id, recorded_at ASC)
    WHERE trip_id IS NOT NULL;