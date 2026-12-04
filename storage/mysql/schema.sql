CREATE TABLE IF NOT EXISTS terminals (
    stop_id VARCHAR(16) NOT NULL,
    stop_name VARCHAR(120) NOT NULL,
    stop_type VARCHAR(32) NOT NULL,
    latitude DECIMAL(9, 6) NOT NULL,
    longitude DECIMAL(9, 6) NOT NULL,
    geofence_radius_m SMALLINT UNSIGNED NOT NULL,
    verification_status VARCHAR(40) NOT NULL,
    PRIMARY KEY (stop_id),
    CONSTRAINT chk_terminals_latitude CHECK (latitude BETWEEN -90 AND 90),
    CONSTRAINT chk_terminals_longitude CHECK (longitude BETWEEN -180 AND 180),
    CONSTRAINT chk_terminals_geofence CHECK (geofence_radius_m > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS routes (
    route_id VARCHAR(16) NOT NULL,
    route_name VARCHAR(120) NOT NULL,
    start_terminal_id VARCHAR(16) NOT NULL,
    end_terminal_id VARCHAR(16) NOT NULL,
    planned_bus_count TINYINT UNSIGNED NOT NULL,
    status VARCHAR(20) NOT NULL,
    PRIMARY KEY (route_id),
    CONSTRAINT chk_routes_distinct_terminals
        CHECK (start_terminal_id <> end_terminal_id),
    CONSTRAINT chk_routes_planned_bus_count
        CHECK (planned_bus_count > 0),
    CONSTRAINT fk_routes_start_terminal
        FOREIGN KEY (start_terminal_id) REFERENCES terminals (stop_id),
    CONSTRAINT fk_routes_end_terminal
        FOREIGN KEY (end_terminal_id) REFERENCES terminals (stop_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS buses (
    bus_id VARCHAR(24) NOT NULL,
    route_id VARCHAR(16) NOT NULL,
    PRIMARY KEY (bus_id),
    UNIQUE KEY uq_buses_bus_route (bus_id, route_id),
    CONSTRAINT fk_buses_route
        FOREIGN KEY (route_id) REFERENCES routes (route_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS schedules (
    schedule_id VARCHAR(24) NOT NULL,
    bus_id VARCHAR(24) NOT NULL,
    route_id VARCHAR(16) NOT NULL,
    start_terminal_id VARCHAR(16) NOT NULL,
    end_terminal_id VARCHAR(16) NOT NULL,
    initial_departure_time TIME NOT NULL,
    PRIMARY KEY (schedule_id),
    UNIQUE KEY uq_schedules_bus_departure (bus_id, initial_departure_time),
    CONSTRAINT fk_schedules_bus_route
        FOREIGN KEY (bus_id, route_id) REFERENCES buses (bus_id, route_id),
    CONSTRAINT fk_schedules_start_terminal
        FOREIGN KEY (start_terminal_id) REFERENCES terminals (stop_id),
    CONSTRAINT fk_schedules_end_terminal
        FOREIGN KEY (end_terminal_id) REFERENCES terminals (stop_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS schedule_config (
    config_id TINYINT UNSIGNED NOT NULL,
    schedule_type VARCHAR(32) NOT NULL,
    operating_start_time TIME NOT NULL,
    operating_end_time TIME NOT NULL,
    initial_departure_interval_minutes SMALLINT UNSIGNED NOT NULL,
    terminal_dwell_minutes SMALLINT UNSIGNED NOT NULL,
    round_trip_enabled BOOLEAN NOT NULL,
    PRIMARY KEY (config_id),
    CONSTRAINT chk_schedule_config_singleton CHECK (config_id = 1),
    CONSTRAINT chk_schedule_config_interval
        CHECK (initial_departure_interval_minutes > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
