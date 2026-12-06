CREATE TABLE IF NOT EXISTS current_positions (
    bus_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL UNIQUE,
    device_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    speed_kmh DOUBLE PRECISION NOT NULL,
    heading DOUBLE PRECISION NOT NULL,
    passengers_in INTEGER NOT NULL,
    passengers_out INTEGER NOT NULL,
    occupancy INTEGER NOT NULL,
    raw_payload JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS current_positions_route_idx
    ON current_positions (route_id);
