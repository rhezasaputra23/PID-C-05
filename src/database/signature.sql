CREATE TABLE IF NOT EXISTS signature_state (
    bus_id TEXT PRIMARY KEY,
    route_id TEXT NOT NULL,
    initialized BOOLEAN NOT NULL DEFAULT FALSE,
    active_stop_id TEXT,
    last_reading_time TIMESTAMPTZ,
    deviation_readings SMALLINT NOT NULL DEFAULT 0
        CHECK (deviation_readings BETWEEN 0 AND 2),
    deviation_active BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stop_events (
    event_id BIGSERIAL PRIMARY KEY,
    message_id TEXT NOT NULL,
    bus_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    stop_id TEXT NOT NULL,
    stop_name TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('arrival', 'departure')),
    event_time TIMESTAMPTZ NOT NULL,
    scheduled_time TIMESTAMPTZ,
    delay_seconds INTEGER,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    UNIQUE (message_id, stop_id, event_type)
);

CREATE INDEX IF NOT EXISTS stop_events_time_idx
    ON stop_events (event_time DESC);

CREATE TABLE IF NOT EXISTS signature_alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    alert_key TEXT NOT NULL UNIQUE,
    message_id TEXT NOT NULL,
    bus_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    alert_type TEXT NOT NULL
        CHECK (alert_type IN ('late_arrival', 'route_deviation')),
    event_time TIMESTAMPTZ NOT NULL,
    stop_id TEXT,
    resolved_at TIMESTAMPTZ,
    observed_value DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    details JSONB NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS signature_alerts_open_deviation_idx
    ON signature_alerts (bus_id, alert_type)
    WHERE alert_type = 'route_deviation' AND resolved_at IS NULL;

CREATE INDEX IF NOT EXISTS signature_alerts_time_idx
    ON signature_alerts (event_time DESC);

ALTER TABLE signature_state
    ADD COLUMN IF NOT EXISTS last_valid_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_valid_latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS last_valid_longitude DOUBLE PRECISION;

CREATE TABLE IF NOT EXISTS seen_telemetry_messages (
    message_id TEXT PRIMARY KEY,
    bus_id TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS data_quality_counts (
    dirty_type TEXT PRIMARY KEY
        CHECK (dirty_type IN (
            'missing_coordinates',
            'gps_jump',
            'duplicate',
            'late_out_of_order'
        )),
    disposition TEXT NOT NULL,
    injected_count BIGINT NOT NULL DEFAULT 0,
    detected_count BIGINT NOT NULL DEFAULT 0,
    handled_count BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE stop_events
    DROP CONSTRAINT IF EXISTS stop_events_event_type_check;
ALTER TABLE stop_events
    ADD CONSTRAINT stop_events_event_type_check
    CHECK (event_type IN ('arrival', 'departure', 'missed'));

CREATE INDEX IF NOT EXISTS stop_events_bus_scheduled_idx
    ON stop_events (bus_id, stop_id, scheduled_time)
    WHERE scheduled_time IS NOT NULL;

ALTER TABLE signature_alerts
    DROP CONSTRAINT IF EXISTS signature_alerts_alert_type_check;
ALTER TABLE signature_alerts
    ADD CONSTRAINT signature_alerts_alert_type_check
    CHECK (alert_type IN ('late_arrival', 'route_deviation', 'missed_stop'));

CREATE TABLE IF NOT EXISTS telemetry_kpi_samples (
    message_id TEXT PRIMARY KEY,
    bus_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    speed_kmh DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS telemetry_kpi_samples_time_idx
    ON telemetry_kpi_samples (event_time DESC);

CREATE TABLE IF NOT EXISTS streaming_window_kpis (
    window_minutes INTEGER PRIMARY KEY CHECK (window_minutes IN (1, 15)),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    avg_speed_kmh DOUBLE PRECISION NOT NULL,
    moving_buses INTEGER NOT NULL,
    stopped_buses INTEGER NOT NULL,
    sample_count INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
