-- Star schema warehouse for historical 7-day bus stop performance and batch DQ reporting.

CREATE TABLE IF NOT EXISTS dim_route (
    route_key SERIAL PRIMARY KEY,
    route_id TEXT NOT NULL UNIQUE,
    route_name TEXT NOT NULL,
    cycle_duration_minutes INTEGER NOT NULL,
    stop_count INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_bus (
    bus_key SERIAL PRIMARY KEY,
    bus_id TEXT NOT NULL UNIQUE,
    route_id TEXT NOT NULL,
    capacity INTEGER NOT NULL DEFAULT 40,
    first_departure_time TIME NOT NULL,
    service_end_time TIME NOT NULL,
    repeat_interval_minutes INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_stop (
    stop_key SERIAL PRIMARY KEY,
    stop_id TEXT NOT NULL UNIQUE,
    stop_name TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,
    year SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    day SMALLINT NOT NULL,
    hour SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    day_name TEXT NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_peak_hour BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_stop_event (
    stop_event_key BIGSERIAL PRIMARY KEY,
    event_natural_key TEXT NOT NULL UNIQUE,
    bus_key INTEGER NOT NULL REFERENCES dim_bus (bus_key),
    route_key INTEGER NOT NULL REFERENCES dim_route (route_key),
    stop_key INTEGER NOT NULL REFERENCES dim_stop (stop_key),
    time_key INTEGER NOT NULL REFERENCES dim_time (time_key),
    scheduled_time TIMESTAMPTZ NOT NULL,
    observed_time TIMESTAMPTZ,
    departure_time TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('on_time', 'late', 'missed')),
    is_observed BOOLEAN NOT NULL,
    is_on_time BOOLEAN NOT NULL,
    is_late BOOLEAN NOT NULL,
    is_missed BOOLEAN NOT NULL,
    delay_seconds INTEGER NOT NULL DEFAULT 0,
    passengers_in INTEGER NOT NULL DEFAULT 0,
    passengers_out INTEGER NOT NULL DEFAULT 0,
    occupancy INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT 'batch_etl',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS fact_stop_event_route_time_idx
    ON fact_stop_event (route_key, scheduled_time DESC);

CREATE INDEX IF NOT EXISTS fact_stop_event_bus_time_idx
    ON fact_stop_event (bus_key, scheduled_time DESC);

CREATE TABLE IF NOT EXISTS etl_batch_runs (
    run_id TEXT PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status TEXT NOT NULL CHECK (status IN ('success', 'failed')),
    raw_record_count BIGINT NOT NULL DEFAULT 0,
    valid_record_count BIGINT NOT NULL DEFAULT 0,
    fact_rows_upserted BIGINT NOT NULL DEFAULT 0,
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ,
    details JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS batch_data_quality_reports (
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
    last_run_id TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
