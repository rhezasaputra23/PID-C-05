import argparse
import json
import os
import sys
from datetime import time
from decimal import Decimal
from pathlib import Path
from typing import Any


ROOT_DIR = Path(__file__).resolve().parents[2]
ROUTES_DIR = ROOT_DIR / "data" / "routes"

TERMINAL_UPSERT = """
    INSERT INTO terminals (
        stop_id, stop_name, stop_type, latitude, longitude,
        geofence_radius_m, verification_status
    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        stop_name = VALUES(stop_name),
        stop_type = VALUES(stop_type),
        latitude = VALUES(latitude),
        longitude = VALUES(longitude),
        geofence_radius_m = VALUES(geofence_radius_m),
        verification_status = VALUES(verification_status)
"""

ROUTE_UPSERT = """
    INSERT INTO routes (
        route_id, route_name, start_terminal_id, end_terminal_id,
        planned_bus_count, status
    ) VALUES (%s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        route_name = VALUES(route_name),
        start_terminal_id = VALUES(start_terminal_id),
        end_terminal_id = VALUES(end_terminal_id),
        planned_bus_count = VALUES(planned_bus_count),
        status = VALUES(status)
"""

BUS_UPSERT = """
    INSERT INTO buses (bus_id, route_id) VALUES (%s, %s)
    ON DUPLICATE KEY UPDATE route_id = VALUES(route_id)
"""

SCHEDULE_UPSERT = """
    INSERT INTO schedules (
        schedule_id, bus_id, route_id, start_terminal_id,
        end_terminal_id, initial_departure_time
    ) VALUES (%s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        bus_id = VALUES(bus_id),
        route_id = VALUES(route_id),
        start_terminal_id = VALUES(start_terminal_id),
        end_terminal_id = VALUES(end_terminal_id),
        initial_departure_time = VALUES(initial_departure_time)
"""

SCHEDULE_CONFIG_UPSERT = """
    INSERT INTO schedule_config (
        config_id, schedule_type, operating_start_time, operating_end_time,
        initial_departure_interval_minutes, terminal_dwell_minutes,
        round_trip_enabled
    ) VALUES (1, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        schedule_type = VALUES(schedule_type),
        operating_start_time = VALUES(operating_start_time),
        operating_end_time = VALUES(operating_end_time),
        initial_departure_interval_minutes =
            VALUES(initial_departure_interval_minutes),
        terminal_dwell_minutes = VALUES(terminal_dwell_minutes),
        round_trip_enabled = VALUES(round_trip_enabled)
"""

MASTER_DATA_SELECTS = {
    "terminals": """
        SELECT stop_id, stop_name, latitude, longitude, geofence_radius_m,
               verification_status
        FROM terminals
        ORDER BY stop_id
    """,
    "routes": """
        SELECT route_id, route_name, start_terminal_id, end_terminal_id, status
        FROM routes
        ORDER BY route_id
    """,
    "buses": """
        SELECT bus_id, route_id
        FROM buses
        ORDER BY bus_id
    """,
}


def _read_json(filename: str) -> dict[str, Any]:
    path = ROUTES_DIR / filename
    with path.open(encoding="utf-8") as source:
        data = json.load(source)
    if not isinstance(data, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return data


def _index_unique(records: list[dict[str, Any]], key: str, label: str) -> dict[str, dict[str, Any]]:
    indexed = {}
    for record in records:
        identifier = record.get(key)
        if not isinstance(identifier, str) or not identifier:
            raise ValueError(f"{label} has a missing or invalid {key}")
        if identifier in indexed:
            raise ValueError(f"Duplicate {key} in {label}: {identifier}")
        indexed[identifier] = record
    return indexed


def _parse_time(value: Any, label: str) -> time:
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a time string")
    try:
        return time.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"Invalid time for {label}: {value}") from error


def load_and_validate_master_data() -> dict[str, Any]:
    routes_data = _read_json("routes.json")
    stops_data = _read_json("stops.json")
    schedules_data = _read_json("schedules.json")

    raw_terminals = stops_data.get("stops")
    raw_routes = routes_data.get("routes")
    raw_schedules = schedules_data.get("schedules")
    config = schedules_data.get("schedule_config")
    if not isinstance(raw_terminals, list) or not isinstance(raw_routes, list):
        raise ValueError("routes.json and stops.json must contain their expected lists")
    if not isinstance(raw_schedules, list) or not isinstance(config, dict):
        raise ValueError("schedules.json must contain schedules and schedule_config")

    terminals = _index_unique(raw_terminals, "stop_id", "terminals")
    routes = _index_unique(raw_routes, "route_id", "routes")
    _index_unique(raw_schedules, "schedule_id", "schedules")
    schedules_by_bus = _index_unique(raw_schedules, "bus_id", "schedules")

    for terminal in terminals.values():
        latitude = float(terminal["latitude"])
        longitude = float(terminal["longitude"])
        if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
            raise ValueError(f"Invalid coordinates for terminal {terminal['stop_id']}")
        if int(terminal["geofence_radius_m"]) <= 0:
            raise ValueError(f"Invalid geofence radius for terminal {terminal['stop_id']}")

    route_schedule_counts = {route_id: 0 for route_id in routes}
    for route_id, route in routes.items():
        for endpoint_key in ("start_terminal_id", "end_terminal_id"):
            if route[endpoint_key] not in terminals:
                raise ValueError(
                    f"Route {route_id} references unknown terminal {route[endpoint_key]}"
                )
        if int(route["bus_count"]) <= 0:
            raise ValueError(f"Route {route_id} must have a positive bus_count")

    for schedule in raw_schedules:
        route_id = schedule["route_id"]
        route = routes.get(route_id)
        if route is None:
            raise ValueError(f"Schedule references unknown route: {route_id}")
        if schedule["start_terminal_id"] not in terminals:
            raise ValueError(
                f"Schedule references unknown terminal: {schedule['start_terminal_id']}"
            )
        if schedule["end_terminal_id"] not in terminals:
            raise ValueError(
                f"Schedule references unknown terminal: {schedule['end_terminal_id']}"
            )
        if (
            schedule["start_terminal_id"] != route["start_terminal_id"]
            or schedule["end_terminal_id"] != route["end_terminal_id"]
        ):
            raise ValueError(
                f"Schedule {schedule['schedule_id']} endpoints do not match route {route_id}"
            )
        _parse_time(
            schedule["initial_departure_time"],
            f"schedule {schedule['schedule_id']} initial_departure_time",
        )
        route_schedule_counts[route_id] += 1

    for route_id, route in routes.items():
        if route_schedule_counts[route_id] != int(route["bus_count"]):
            raise ValueError(
                f"Route {route_id} expects {route['bus_count']} schedules but has "
                f"{route_schedule_counts[route_id]}"
            )

    _parse_time(config.get("operating_start_time"), "operating_start_time")
    _parse_time(config.get("operating_end_time"), "operating_end_time")
    interval = int(config["initial_departure_interval_minutes"])
    dwell = int(config["terminal_dwell_minutes"])
    if interval <= 0 or dwell < 0:
        raise ValueError("Schedule interval must be positive and dwell time nonnegative")
    if not isinstance(config.get("round_trip_enabled"), bool):
        raise ValueError("round_trip_enabled must be a boolean")

    buses = [
        {"bus_id": schedule["bus_id"], "route_id": schedule["route_id"]}
        for schedule in raw_schedules
    ]

    return {
        "terminals": list(terminals.values()),
        "routes": list(routes.values()),
        "buses": buses,
        "schedules": raw_schedules,
        "schedule_config": config,
        "terminal_count": len(terminals),
        "route_count": len(routes),
        "bus_count": len(schedules_by_bus),
        "schedule_count": len(raw_schedules),
    }


def connect_mysql_from_env():
    required = ("MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DATABASE")
    missing = [name for name in required if name not in os.environ]
    if missing:
        raise RuntimeError("Set these connection variables first: " + ", ".join(missing))

    try:
        import mysql.connector
    except ImportError as error:
        raise RuntimeError(
            "MySQL driver is missing; install src/storage/mysql/requirements.txt"
        ) from error

    return mysql.connector.connect(
        host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
    )


def read_master_data(connection: Any) -> dict[str, list[dict[str, Any]]]:
    """Read the MySQL reference records in the shape expected by the warehouse."""
    cursor = connection.cursor(dictionary=True)
    try:
        master_data = {}
        for table, query in MASTER_DATA_SELECTS.items():
            cursor.execute(query)
            master_data[table] = cursor.fetchall()
        return master_data
    finally:
        cursor.close()


def seed_database(data: dict[str, Any]) -> None:
    connection = connect_mysql_from_env()
    cursor = connection.cursor()
    try:
        connection.start_transaction()
        cursor.executemany(
            TERMINAL_UPSERT,
            [
                (
                    row["stop_id"],
                    row["stop_name"],
                    row["stop_type"],
                    Decimal(str(row["latitude"])),
                    Decimal(str(row["longitude"])),
                    int(row["geofence_radius_m"]),
                    row["verification_status"],
                )
                for row in data["terminals"]
            ],
        )
        cursor.executemany(
            ROUTE_UPSERT,
            [
                (
                    row["route_id"],
                    row["route_name"],
                    row["start_terminal_id"],
                    row["end_terminal_id"],
                    int(row["bus_count"]),
                    row["status"],
                )
                for row in data["routes"]
            ],
        )
        cursor.executemany(
            BUS_UPSERT,
            [(row["bus_id"], row["route_id"]) for row in data["buses"]],
        )
        cursor.executemany(
            SCHEDULE_UPSERT,
            [
                (
                    row["schedule_id"],
                    row["bus_id"],
                    row["route_id"],
                    row["start_terminal_id"],
                    row["end_terminal_id"],
                    _parse_time(
                        row["initial_departure_time"],
                        f"schedule {row['schedule_id']} initial_departure_time",
                    ),
                )
                for row in data["schedules"]
            ],
        )
        config = data["schedule_config"]
        cursor.execute(
            SCHEDULE_CONFIG_UPSERT,
            (
                config["schedule_type"],
                _parse_time(config["operating_start_time"], "operating_start_time"),
                _parse_time(config["operating_end_time"], "operating_end_time"),
                int(config["initial_departure_interval_minutes"]),
                int(config["terminal_dwell_minutes"]),
                config["round_trip_enabled"],
            ),
        )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Load the bus-route MySQL master data")
    parser.add_argument(
        "--check",
        action="store_true",
        help="validate the route JSON files without connecting to MySQL",
    )
    args = parser.parse_args()

    try:
        data = load_and_validate_master_data()
        print(
            "Validated master data: "
            f"{data['route_count']} routes, {data['terminal_count']} terminals, "
            f"{data['bus_count']} buses, {data['schedule_count']} schedules."
        )
        if not args.check:
            seed_database(data)
            print("MySQL master data loaded successfully.")
    except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError, RuntimeError) as error:
        print(f"Master-data load failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
