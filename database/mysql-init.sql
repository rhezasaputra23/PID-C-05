-- Stop names and corridor endpoints are based on published Trans Jatim Malang routes.
-- Coordinates and road geometry are derived from OpenStreetMap/OSRM, accessed 2026-12-06.
-- OSM data is © OpenStreetMap contributors (ODbL): https://www.openstreetmap.org/copyright

SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS routes (
    route_id VARCHAR(10) PRIMARY KEY,
    route_name VARCHAR(80) NOT NULL,
    service_start_time TIME NOT NULL,
    service_end_time TIME NOT NULL,
    cycle_duration_minutes SMALLINT UNSIGNED NOT NULL,
    road_geometry_json LONGTEXT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS stops (
    stop_id VARCHAR(20) PRIMARY KEY,
    stop_name VARCHAR(100) NOT NULL,
    latitude DECIMAL(9, 6) NOT NULL,
    longitude DECIMAL(9, 6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS route_stops (
    route_id VARCHAR(10) NOT NULL,
    stop_id VARCHAR(20) NOT NULL,
    stop_sequence TINYINT UNSIGNED NOT NULL,
    travel_minutes_from_previous SMALLINT UNSIGNED NOT NULL,
    PRIMARY KEY (route_id, stop_sequence),
    CONSTRAINT route_stops_route_fk
        FOREIGN KEY (route_id) REFERENCES routes (route_id),
    CONSTRAINT route_stops_stop_fk
        FOREIGN KEY (stop_id) REFERENCES stops (stop_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bus_schedules (
    bus_id VARCHAR(12) PRIMARY KEY,
    route_id VARCHAR(10) NOT NULL,
    first_departure_time TIME NOT NULL,
    service_end_time TIME NOT NULL,
    terminal_dwell_minutes TINYINT UNSIGNED NOT NULL,
    repeat_interval_minutes SMALLINT UNSIGNED NOT NULL,
    CONSTRAINT bus_schedules_route_fk
        FOREIGN KEY (route_id) REFERENCES routes (route_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO routes (
    route_id, route_name, service_start_time, service_end_time,
    cycle_duration_minutes, road_geometry_json
) VALUES
    ('MLG-01', 'Trans Jatim Koridor I Malang Raya (Hamid Rusdi–Batu)', '04:00:00', '22:00:00', 210, '[[112.644268,-8.02645],[112.642891,-8.025861],[112.643476,-8.01333],[112.644797,-8.012922],[112.643502,-8.012855],[112.644044,-8.004053],[112.64881,-7.992089],[112.662719,-7.980731],[112.669156,-7.979971],[112.671592,-7.975848],[112.670371,-7.974835],[112.671726,-7.975814],[112.668818,-7.980225],[112.662737,-7.980842],[112.659676,-7.979193],[112.6546,-7.981445],[112.645144,-7.978288],[112.638568,-7.973565],[112.638063,-7.980255],[112.638138,-7.978464],[112.638478,-7.973539],[112.636653,-7.973447],[112.636841,-7.977743],[112.633692,-7.977642],[112.630002,-7.979973],[112.62932,-7.976481],[112.627007,-7.975875],[112.628015,-7.972753],[112.623884,-7.968825],[112.623084,-7.969769],[112.623308,-7.968622],[112.613514,-7.963946],[112.613529,-7.957699],[112.608968,-7.951418],[112.610302,-7.943121],[112.602684,-7.932079],[112.602644,-7.927353],[112.598986,-7.92415],[112.598045,-7.925296],[112.59891,-7.924096],[112.58914,-7.917784],[112.580079,-7.910047],[112.577855,-7.906418],[112.569101,-7.905017],[112.558562,-7.900852],[112.556519,-7.897514],[112.537245,-7.881508],[112.533111,-7.882007],[112.529571,-7.883066],[112.529282,-7.880827],[112.53461,-7.879202],[112.556519,-7.897514],[112.558562,-7.900852],[112.569101,-7.905017],[112.577855,-7.906418],[112.580079,-7.910047],[112.58914,-7.917784],[112.598986,-7.92415],[112.598045,-7.925296],[112.59891,-7.924096],[112.602644,-7.927353],[112.602684,-7.932079],[112.610302,-7.943121],[112.608764,-7.948243],[112.610634,-7.954351],[112.61266,-7.956559],[112.615598,-7.955922],[112.625765,-7.962189],[112.620646,-7.975847],[112.627444,-7.98086],[112.630342,-7.981632],[112.630002,-7.979973],[112.62951,-7.976478],[112.636816,-7.977495],[112.637706,-7.980789],[112.638138,-7.978464],[112.639589,-7.974325],[112.645144,-7.978288],[112.654684,-7.981403],[112.659646,-7.97911],[112.662719,-7.980731],[112.66886,-7.980069],[112.671592,-7.975848],[112.670371,-7.974835],[112.671726,-7.975814],[112.669376,-7.979966],[112.662789,-7.980809],[112.64881,-7.992089],[112.644044,-8.004053],[112.643502,-8.012855],[112.644797,-8.012922],[112.643476,-8.01333],[112.642903,-8.025645],[112.645399,-8.026164],[112.644268,-8.02645]]'),
    ('MLG-02', 'Trans Jatim Koridor II Malang Raya (Talangagung–Madyopuro)', '05:00:00', '21:00:00', 180, '[[112.557923,-8.127726],[112.557972,-8.12519],[112.561671,-8.126741],[112.562698,-8.128716],[112.573932,-8.13366],[112.570128,-8.143744],[112.569827,-8.142593],[112.568242,-8.145939],[112.584249,-8.153224],[112.594048,-8.155743],[112.603891,-8.162461],[112.637586,-8.1773],[112.639592,-8.177163],[112.638233,-8.17657],[112.644322,-8.155419],[112.643358,-8.14119],[112.636762,-8.118245],[112.635357,-8.099562],[112.637311,-8.085463],[112.640739,-8.076963],[112.643204,-8.056852],[112.642903,-8.025645],[112.645399,-8.026164],[112.644268,-8.02645],[112.642891,-8.025861],[112.643476,-8.01333],[112.644797,-8.012922],[112.643502,-8.012855],[112.644044,-8.004053],[112.64881,-7.992089],[112.662719,-7.980731],[112.669156,-7.979971],[112.671592,-7.975848],[112.670371,-7.974835],[112.671726,-7.975814],[112.669376,-7.979966],[112.662789,-7.980809],[112.64881,-7.992089],[112.644044,-8.004053],[112.643502,-8.012855],[112.644797,-8.012922],[112.643476,-8.01333],[112.642903,-8.025645],[112.645399,-8.026164],[112.644268,-8.02645],[112.642874,-8.02639],[112.643204,-8.056852],[112.640739,-8.076963],[112.637311,-8.085463],[112.635357,-8.099562],[112.636762,-8.118245],[112.643358,-8.14119],[112.644322,-8.155419],[112.638233,-8.17657],[112.639592,-8.177163],[112.637586,-8.1773],[112.603891,-8.162461],[112.594048,-8.155743],[112.584249,-8.153224],[112.568242,-8.145939],[112.569827,-8.142593],[112.570128,-8.143744],[112.573932,-8.13366],[112.562698,-8.128716],[112.557972,-8.12519],[112.557923,-8.127726]]')
ON DUPLICATE KEY UPDATE
    route_name = VALUES(route_name),
    service_start_time = VALUES(service_start_time),
    service_end_time = VALUES(service_end_time),
    cycle_duration_minutes = VALUES(cycle_duration_minutes),
    road_geometry_json = VALUES(road_geometry_json);

INSERT INTO stops (stop_id, stop_name, latitude, longitude) VALUES
    ('TJ1-HR', 'Terminal Hamid Rusdi', -8.026450, 112.644268),
    ('TJ1-GOR', 'Shelter GOR Ken Arok 1', -8.012922, 112.644797),
    ('TJ1-MAD', 'Terminal Madyopuro', -7.974835, 112.670371),
    ('TJ1-STA', 'Shelter Stasiun Malang Kota Baru Barat', -7.978464, 112.638138),
    ('TJ1-KAY', 'Shelter Kajoetangan', -7.979973, 112.630002),
    ('TJ1-LAN', 'Terminal Landungsari', -7.925296, 112.598045),
    ('TJ1-BAT', 'Terminal Batu', -7.882007, 112.533111),
    ('TJ2-TAL', 'Terminal Talangagung', -8.127726, 112.557923),
    ('TJ2-KAN', 'Shelter RSUD Kanjuruhan', -8.143744, 112.570128),
    ('TJ2-GON', 'Shelter Gondanglegi Kulon 1', -8.176570, 112.638233),
    ('TJ2-BUL', 'Rambu Bululawang 2 (Koramil)', -8.076963, 112.640739)
ON DUPLICATE KEY UPDATE
    stop_name = VALUES(stop_name),
    latitude = VALUES(latitude),
    longitude = VALUES(longitude);

INSERT INTO route_stops (
    route_id, stop_id, stop_sequence, travel_minutes_from_previous
) VALUES
    ('MLG-01', 'TJ1-HR', 1, 0),
    ('MLG-01', 'TJ1-GOR', 2, 8),
    ('MLG-01', 'TJ1-MAD', 3, 19),
    ('MLG-01', 'TJ1-STA', 4, 17),
    ('MLG-01', 'TJ1-KAY', 5, 9),
    ('MLG-01', 'TJ1-LAN', 6, 28),
    ('MLG-01', 'TJ1-BAT', 7, 29),
    ('MLG-01', 'TJ1-LAN', 8, 27),
    ('MLG-01', 'TJ1-KAY', 9, 25),
    ('MLG-01', 'TJ1-STA', 10, 7),
    ('MLG-01', 'TJ1-MAD', 11, 16),
    ('MLG-01', 'TJ1-GOR', 12, 16),
    ('MLG-01', 'TJ1-HR', 13, 9),
    ('MLG-02', 'TJ2-TAL', 1, 0),
    ('MLG-02', 'TJ2-KAN', 2, 10),
    ('MLG-02', 'TJ2-GON', 3, 16),
    ('MLG-02', 'TJ2-BUL', 4, 28),
    ('MLG-02', 'TJ1-HR', 5, 15),
    ('MLG-02', 'TJ1-GOR', 6, 6),
    ('MLG-02', 'TJ1-MAD', 7, 15),
    ('MLG-02', 'TJ1-GOR', 8, 15),
    ('MLG-02', 'TJ1-HR', 9, 9),
    ('MLG-02', 'TJ2-BUL', 10, 13),
    ('MLG-02', 'TJ2-GON', 11, 28),
    ('MLG-02', 'TJ2-KAN', 12, 18),
    ('MLG-02', 'TJ2-TAL', 13, 7)
ON DUPLICATE KEY UPDATE
    stop_id = VALUES(stop_id),
    travel_minutes_from_previous = VALUES(travel_minutes_from_previous);

INSERT INTO bus_schedules (
    bus_id, route_id, first_departure_time, service_end_time,
    terminal_dwell_minutes, repeat_interval_minutes
) VALUES
    ('BUS-001', 'MLG-01', '04:00:00', '22:00:00', 10, 220),
    ('BUS-002', 'MLG-01', '04:22:00', '22:00:00', 10, 220),
    ('BUS-003', 'MLG-01', '04:44:00', '22:00:00', 10, 220),
    ('BUS-004', 'MLG-01', '05:06:00', '22:00:00', 10, 220),
    ('BUS-005', 'MLG-01', '05:28:00', '22:00:00', 10, 220),
    ('BUS-006', 'MLG-01', '05:50:00', '22:00:00', 10, 220),
    ('BUS-007', 'MLG-01', '06:12:00', '22:00:00', 10, 220),
    ('BUS-008', 'MLG-01', '06:34:00', '22:00:00', 10, 220),
    ('BUS-009', 'MLG-01', '06:56:00', '22:00:00', 10, 220),
    ('BUS-010', 'MLG-01', '07:18:00', '22:00:00', 10, 220),
    ('BUS-011', 'MLG-02', '05:00:00', '21:00:00', 10, 190),
    ('BUS-012', 'MLG-02', '05:19:00', '21:00:00', 10, 190),
    ('BUS-013', 'MLG-02', '05:38:00', '21:00:00', 10, 190),
    ('BUS-014', 'MLG-02', '05:57:00', '21:00:00', 10, 190),
    ('BUS-015', 'MLG-02', '06:16:00', '21:00:00', 10, 190),
    ('BUS-016', 'MLG-02', '06:35:00', '21:00:00', 10, 190),
    ('BUS-017', 'MLG-02', '06:54:00', '21:00:00', 10, 190),
    ('BUS-018', 'MLG-02', '07:13:00', '21:00:00', 10, 190),
    ('BUS-019', 'MLG-02', '07:32:00', '21:00:00', 10, 190),
    ('BUS-020', 'MLG-02', '07:51:00', '21:00:00', 10, 190)
ON DUPLICATE KEY UPDATE
    route_id = VALUES(route_id),
    first_departure_time = VALUES(first_departure_time),
    service_end_time = VALUES(service_end_time),
    terminal_dwell_minutes = VALUES(terminal_dwell_minutes),
    repeat_interval_minutes = VALUES(repeat_interval_minutes);
