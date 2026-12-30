CREATE TABLE IF NOT EXISTS gtfs_history.service_alerts (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_id             SMALLINT NOT NULL,
    alert_id            TEXT NOT NULL,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,

    first_seen_at       TIMESTAMPTZ NOT NULL,
    last_seen_at        TIMESTAMPTZ NOT NULL,
    ended_at            TIMESTAMPTZ,

    cause               SMALLINT,
    effect              SMALLINT,
    severity_level      SMALLINT,

    -- Full GTFS-RT payloads preserved for enthusiast APIs
    active_periods      JSONB NOT NULL DEFAULT '[]'::jsonb,
    informed_entities   JSONB NOT NULL DEFAULT '[]'::jsonb,
    header_text         JSONB,
    description_text    JSONB,
    url                 JSONB
);

-- Guarantees only one active record per (feed_id, alert_id), while allowing
-- past ended records with the same alert_id to coexist for 7-day history.
CREATE UNIQUE INDEX IF NOT EXISTS idx_alerts_active_unique
    ON gtfs_history.service_alerts (feed_id, alert_id)
    WHERE is_active = TRUE;

-- Fast lookup for recent alerts per city
CREATE INDEX IF NOT EXISTS idx_alerts_feed_seen
    ON gtfs_history.service_alerts (feed_id, last_seen_at DESC);

-- Fast filtering like "alerts affecting route X or stop Y"
CREATE INDEX IF NOT EXISTS idx_alerts_entities_gin
    ON gtfs_history.service_alerts USING GIN (informed_entities jsonb_path_ops);