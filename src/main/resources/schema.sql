CREATE TABLE IF NOT EXISTS qualified_events (
    id                    BIGSERIAL PRIMARY KEY,
    device_id             BIGINT NOT NULL,
    vehicle_id            VARCHAR(20),
    source_id             VARCHAR(20),
    pid                   JSONB,
    pid_value             JSONB,
    event_timestamp       TIMESTAMPTZ NOT NULL,
    ingested_at           TIMESTAMPTZ NOT NULL,
    quality_lane          VARCHAR(10) NOT NULL,
    transmission_delay_ms BIGINT,
    was_in_order          BOOLEAN,
    classified_at         TIMESTAMPTZ NOT NULL,
    created_at            TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_device_id ON qualified_events(device_id);
CREATE INDEX IF NOT EXISTS idx_quality_lane ON qualified_events(quality_lane);
CREATE INDEX IF NOT EXISTS idx_event_timestamp ON qualified_events(event_timestamp);

