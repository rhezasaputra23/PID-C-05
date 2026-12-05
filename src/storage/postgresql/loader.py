import math
import json
import os
from datetime import date, datetime, time, timezone
from typing import Any, Iterable, Mapping
from uuid import UUID

from storage.etl.telemetry import TelemetryETLResult


_UPSERT_TERMINAL = """
    INSERT INTO warehouse.dim_terminal (
        stop_id, stop_name, latitude, longitude, geofence_radius_m,
        verification_status
    ) VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (stop_id) DO UPDATE SET
        stop_name = EXCLUDED.stop_name,
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        geofence_radius_m = EXCLUDED.geofence_radius_m,
        verification_status = EXCLUDED.verification_status
    RETURNING terminal_key
"""

_UPSERT_ROUTE = """
    INSERT INTO warehouse.dim_route (
        route_id, route_name, start_terminal_key, end_terminal_key, status
    ) VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (route_id) DO UPDATE SET
        route_name = EXCLUDED.route_name,
        start_terminal_key = EXCLUDED.start_terminal_key,
        end_terminal_key = EXCLUDED.end_terminal_key,
        status = EXCLUDED.status
    RETURNING route_key
"""

_UPSERT_BUS = """
    INSERT INTO warehouse.dim_bus (bus_id, passenger_capacity, status)
    VALUES (%s, %s, 'active')
    ON CONFLICT (bus_id) DO UPDATE SET
        passenger_capacity = EXCLUDED.passenger_capacity,
        status = EXCLUDED.status
    RETURNING bus_key
"""

_UPSERT_DATE = """
    INSERT INTO warehouse.dim_date (
        date_key, calendar_date, day_of_week, day_of_month,
        week_of_year, month_of_year, quarter_of_year, calendar_year
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (date_key) DO UPDATE SET calendar_date = EXCLUDED.calendar_date
"""

_UPSERT_TIME = """
    INSERT INTO warehouse.dim_time (
        time_key, clock_time, hour_of_day, minute_of_hour, minute_of_day
    ) VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (time_key) DO UPDATE SET clock_time = EXCLUDED.clock_time
"""

_UPSERT_TELEMETRY = """
    INSERT INTO warehouse.fact_telemetry (
        message_id, bus_key, route_key, event_date_key, event_time_key,
        event_timestamp, received_at, latitude, longitude, speed_kmh, heading,
        passengers_in, passengers_out, occupancy, coordinates_valid,
        is_gps_jump, is_late
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
    )
    ON CONFLICT (message_id) DO UPDATE SET
        bus_key = EXCLUDED.bus_key,
        route_key = EXCLUDED.route_key,
        event_date_key = EXCLUDED.event_date_key,
        event_time_key = EXCLUDED.event_time_key,
        event_timestamp = EXCLUDED.event_timestamp,
        received_at = EXCLUDED.received_at,
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        speed_kmh = EXCLUDED.speed_kmh,
        heading = EXCLUDED.heading,
        passengers_in = EXCLUDED.passengers_in,
        passengers_out = EXCLUDED.passengers_out,
        occupancy = EXCLUDED.occupancy,
        coordinates_valid = EXCLUDED.coordinates_valid,
        is_gps_jump = EXCLUDED.is_gps_jump,
        is_late = EXCLUDED.is_late
"""

_UPSERT_QUALITY = """
    INSERT INTO warehouse.fact_data_quality (
        run_id, dirty_type, report_date_key, source_window_start,
        source_window_end, injected_count, detected_count, handled_count
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (run_id, dirty_type) DO UPDATE SET
        report_date_key = EXCLUDED.report_date_key,
        source_window_start = EXCLUDED.source_window_start,
        source_window_end = EXCLUDED.source_window_end,
        injected_count = EXCLUDED.injected_count,
        detected_count = EXCLUDED.detected_count,
        handled_count = EXCLUDED.handled_count
"""

_UPSERT_STOP_VISIT = """
    INSERT INTO warehouse.fact_stop_visit (
        visit_id, bus_key, route_key, terminal_key, scheduled_date_key,
        scheduled_time_key, scheduled_arrival_at, actual_arrival_date_key,
        actual_arrival_time_key, actual_arrival_at, actual_departure_at,
        is_missed, is_on_time, delay_seconds
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (visit_id) DO UPDATE SET
        bus_key = EXCLUDED.bus_key,
        route_key = EXCLUDED.route_key,
        terminal_key = EXCLUDED.terminal_key,
        scheduled_date_key = EXCLUDED.scheduled_date_key,
        scheduled_time_key = EXCLUDED.scheduled_time_key,
        scheduled_arrival_at = EXCLUDED.scheduled_arrival_at,
        actual_arrival_date_key = EXCLUDED.actual_arrival_date_key,
        actual_arrival_time_key = EXCLUDED.actual_arrival_time_key,
        actual_arrival_at = EXCLUDED.actual_arrival_at,
        actual_departure_at = EXCLUDED.actual_departure_at,
        is_missed = EXCLUDED.is_missed,
        is_on_time = EXCLUDED.is_on_time,
        delay_seconds = EXCLUDED.delay_seconds
"""

_UPSERT_ALERT = """
    INSERT INTO warehouse.fact_alert (
        alert_id, alert_type, bus_key, route_key, terminal_key,
        event_date_key, event_time_key, event_timestamp, source_message_id,
        details
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CAST(%s AS JSONB))
    ON CONFLICT (alert_id) DO UPDATE SET
        alert_type = EXCLUDED.alert_type,
        bus_key = EXCLUDED.bus_key,
        route_key = EXCLUDED.route_key,
        terminal_key = EXCLUDED.terminal_key,
        event_date_key = EXCLUDED.event_date_key,
        event_time_key = EXCLUDED.event_time_key,
        event_timestamp = EXCLUDED.event_timestamp,
        source_message_id = EXCLUDED.source_message_id,
        details = EXCLUDED.details
"""

ALERT_TYPES = {"late_arrival", "missed_stop", "route_deviation"}


def load_telemetry_batch(
    connection: Any,
    result: TelemetryETLResult,
    master_data: Mapping[str, Any],
    run_id: UUID,
    source_window_start: datetime,
    source_window_end: datetime,
    *,
    stop_visits: Iterable[Mapping[str, Any]] = (),
    alerts: Iterable[Mapping[str, Any]] = (),
) -> dict[str, int]:
    """Upsert dimensions, telemetry, stop visits, alerts, and quality counts."""
    run_id = UUID(str(run_id))
    window_start = _as_utc(source_window_start, "source_window_start")
    window_end = _as_utc(source_window_end, "source_window_end")
    if window_end < window_start:
        raise ValueError("source_window_end must not precede source_window_start")

    terminals = master_data.get("terminals")
    routes = master_data.get("routes")
    buses = master_data.get("buses")
    if not all(isinstance(rows, list) for rows in (terminals, routes, buses)):
        raise ValueError("master_data must include terminal, route, and bus lists")

    with connection.transaction():
        with connection.cursor() as cursor:
            terminal_keys = _load_terminals(cursor, terminals)
            route_keys = _load_routes(cursor, routes, terminal_keys)
            bus_keys, bus_routes = _load_buses(cursor, buses)
            route_terminals = {
                row["route_id"]: {
                    row["start_terminal_id"],
                    row["end_terminal_id"],
                }
                for row in routes
            }

            telemetry_count = 0
            for record in result.telemetry.to_dict(orient="records"):
                if not record["is_historical_eligible"]:
                    continue
                bus_id = record["bus_id"]
                if bus_id not in bus_keys:
                    raise ValueError(f"Telemetry references unknown bus: {bus_id}")
                route_id = record.get("route_id")
                if not isinstance(route_id, str) or not route_id.strip():
                    route_id = bus_routes[bus_id]
                if route_id != bus_routes[bus_id]:
                    raise ValueError(
                        f"Telemetry route {route_id} does not match master route "
                        f"{bus_routes[bus_id]} for bus {bus_id}"
                    )
                if route_id not in route_keys:
                    raise ValueError(f"Telemetry references unknown route: {route_id}")

                event_timestamp = _as_utc(record["event_timestamp"], "event_timestamp")
                received_at = _as_utc(record["received_at"], "received_at")
                event_date_key = _upsert_date(cursor, event_timestamp.date())
                event_time_key = _upsert_time(cursor, event_timestamp.time())
                cursor.execute(
                    _UPSERT_TELEMETRY,
                    (
                        record["message_id"],
                        bus_keys[bus_id],
                        route_keys[route_id],
                        event_date_key,
                        event_time_key,
                        event_timestamp,
                        received_at,
                        _nullable_number(record.get("lat")),
                        _nullable_number(record.get("lon")),
                        _nullable_number(record.get("speed_kmh")),
                        _nullable_number(record.get("heading")),
                        _nullable_integer(record.get("passengers_in")),
                        _nullable_integer(record.get("passengers_out")),
                        _nullable_integer(record.get("occupancy")),
                        not record["is_missing_coordinates"],
                        bool(record["is_gps_jump"]),
                        bool(record["is_late"]),
                    ),
                )
                telemetry_count += 1

            stop_visit_count = _load_stop_visits(
                cursor,
                stop_visits,
                bus_keys,
                bus_routes,
                route_keys,
                route_terminals,
                terminal_keys,
            )
            alert_count = _load_alerts(
                cursor,
                alerts,
                bus_keys,
                bus_routes,
                route_keys,
                route_terminals,
                terminal_keys,
            )

            report_date_key = _upsert_date(cursor, window_end.date())
            quality_count = 0
            for quality in result.quality_counts.to_dict(orient="records"):
                cursor.execute(
                    _UPSERT_QUALITY,
                    (
                        run_id,
                        quality["dirty_type"],
                        report_date_key,
                        window_start,
                        window_end,
                        quality["injected_count"],
                        quality["detected_count"],
                        quality["handled_count"],
                    ),
                )
                quality_count += 1

    return {
        "telemetry_rows_upserted": telemetry_count,
        "stop_visits_upserted": stop_visit_count,
        "alerts_upserted": alert_count,
        "quality_rows_upserted": quality_count,
    }


def load_telemetry_batch_from_env(
    result: TelemetryETLResult,
    master_data: Mapping[str, Any],
    run_id: UUID,
    source_window_start: datetime,
    source_window_end: datetime,
    *,
    stop_visits: Iterable[Mapping[str, Any]] = (),
    alerts: Iterable[Mapping[str, Any]] = (),
) -> dict[str, int]:
    dsn = os.environ.get("POSTGRES_DSN")
    if not dsn:
        raise RuntimeError("Set POSTGRES_DSN before loading the warehouse")

    try:
        import psycopg
    except ImportError as error:
        raise RuntimeError(
            "PostgreSQL driver is missing; install src/storage/postgresql/requirements.txt"
        ) from error

    with psycopg.connect(dsn) as connection:
        return load_telemetry_batch(
            connection,
            result,
            master_data,
            run_id,
            source_window_start,
            source_window_end,
            stop_visits=stop_visits,
            alerts=alerts,
        )


def _load_terminals(cursor: Any, rows: list[Mapping[str, Any]]) -> dict[str, int]:
    keys = {}
    for row in rows:
        cursor.execute(
            _UPSERT_TERMINAL,
            (
                row["stop_id"],
                row["stop_name"],
                row["latitude"],
                row["longitude"],
                row["geofence_radius_m"],
                row["verification_status"],
            ),
        )
        keys[row["stop_id"]] = cursor.fetchone()[0]
    return keys


def _load_routes(
    cursor: Any,
    rows: list[Mapping[str, Any]],
    terminal_keys: Mapping[str, int],
) -> dict[str, int]:
    keys = {}
    for row in rows:
        try:
            start_key = terminal_keys[row["start_terminal_id"]]
            end_key = terminal_keys[row["end_terminal_id"]]
        except KeyError as error:
            raise ValueError(f"Route references unknown terminal: {error.args[0]}") from error
        cursor.execute(
            _UPSERT_ROUTE,
            (
                row["route_id"],
                row["route_name"],
                start_key,
                end_key,
                row["status"],
            ),
        )
        keys[row["route_id"]] = cursor.fetchone()[0]
    return keys


def _load_buses(
    cursor: Any, rows: list[Mapping[str, Any]]
) -> tuple[dict[str, int], dict[str, str]]:
    keys = {}
    routes = {}
    for row in rows:
        cursor.execute(_UPSERT_BUS, (row["bus_id"], 40))
        keys[row["bus_id"]] = cursor.fetchone()[0]
        routes[row["bus_id"]] = row["route_id"]
    return keys, routes


def _validate_event_references(
    record: Mapping[str, Any],
    bus_keys: Mapping[str, int],
    bus_routes: Mapping[str, str],
    route_keys: Mapping[str, int],
    route_terminals: Mapping[str, set[str]],
    terminal_keys: Mapping[str, int],
) -> tuple[str, str, str]:
    bus_id = _required_string(record.get("bus_id"), "bus_id")
    route_id = _required_string(record.get("route_id"), "route_id")
    terminal_id = _required_string(record.get("terminal_id"), "terminal_id")

    if bus_id not in bus_keys:
        raise ValueError(f"Event references unknown bus: {bus_id}")
    if route_id not in route_keys:
        raise ValueError(f"Event references unknown route: {route_id}")
    if terminal_id not in terminal_keys:
        raise ValueError(f"Event references unknown terminal: {terminal_id}")
    if bus_routes[bus_id] != route_id:
        raise ValueError(
            f"Event route {route_id} does not match master route "
            f"{bus_routes[bus_id]} for bus {bus_id}"
        )
    if terminal_id not in route_terminals[route_id]:
        raise ValueError(
            f"Terminal {terminal_id} is not an endpoint of route {route_id}"
        )
    return bus_id, route_id, terminal_id


def _load_stop_visits(
    cursor: Any,
    records: Iterable[Mapping[str, Any]],
    bus_keys: Mapping[str, int],
    bus_routes: Mapping[str, str],
    route_keys: Mapping[str, int],
    route_terminals: Mapping[str, set[str]],
    terminal_keys: Mapping[str, int],
) -> int:
    count = 0
    for record in records:
        visit_id = _required_string(record.get("visit_id"), "visit_id")
        bus_id, route_id, terminal_id = _validate_event_references(
            record, bus_keys, bus_routes, route_keys, route_terminals, terminal_keys
        )
        is_missed = record.get("is_missed")
        if not isinstance(is_missed, bool):
            raise ValueError("Stop visit is_missed must be a boolean")

        scheduled_at = _as_utc(
            record.get("scheduled_arrival_at"), "scheduled_arrival_at"
        )
        actual_arrival_at = record.get("actual_arrival_at")
        actual_departure_at = record.get("actual_departure_at")
        if is_missed:
            if actual_arrival_at is not None or actual_departure_at is not None:
                raise ValueError("A missed stop visit cannot have arrival or departure")
            delay_seconds = None
            is_on_time = False
            arrival_date_key = None
            arrival_time_key = None
        else:
            actual_arrival_at = _as_utc(actual_arrival_at, "actual_arrival_at")
            if actual_departure_at is not None:
                actual_departure_at = _as_utc(
                    actual_departure_at, "actual_departure_at"
                )
                if actual_departure_at < actual_arrival_at:
                    raise ValueError("actual_departure_at precedes actual_arrival_at")
            delay_seconds = int((actual_arrival_at - scheduled_at).total_seconds())
            is_on_time = delay_seconds <= 300
            arrival_date_key = _upsert_date(cursor, actual_arrival_at.date())
            arrival_time_key = _upsert_time(cursor, actual_arrival_at.time())

        cursor.execute(
            _UPSERT_STOP_VISIT,
            (
                visit_id,
                bus_keys[bus_id],
                route_keys[route_id],
                terminal_keys[terminal_id],
                _upsert_date(cursor, scheduled_at.date()),
                _upsert_time(cursor, scheduled_at.time()),
                scheduled_at,
                arrival_date_key,
                arrival_time_key,
                actual_arrival_at,
                actual_departure_at,
                is_missed,
                is_on_time,
                delay_seconds,
            ),
        )
        count += 1
    return count


def _load_alerts(
    cursor: Any,
    records: Iterable[Mapping[str, Any]],
    bus_keys: Mapping[str, int],
    bus_routes: Mapping[str, str],
    route_keys: Mapping[str, int],
    route_terminals: Mapping[str, set[str]],
    terminal_keys: Mapping[str, int],
) -> int:
    count = 0
    for record in records:
        alert_id = _required_string(record.get("alert_id"), "alert_id")
        alert_type = _required_string(record.get("alert_type"), "alert_type")
        if alert_type not in ALERT_TYPES:
            raise ValueError(f"Unsupported alert type: {alert_type}")
        bus_id = _required_string(record.get("bus_id"), "bus_id")
        route_id = _required_string(record.get("route_id"), "route_id")
        if bus_id not in bus_keys:
            raise ValueError(f"Alert references unknown bus: {bus_id}")
        if route_id not in route_keys:
            raise ValueError(f"Alert references unknown route: {route_id}")
        if bus_routes[bus_id] != route_id:
            raise ValueError(
                f"Alert route {route_id} does not match master route "
                f"{bus_routes[bus_id]} for bus {bus_id}"
            )

        terminal_id = record.get("terminal_id")
        terminal_key = None
        if terminal_id is not None:
            terminal_id = _required_string(terminal_id, "terminal_id")
            if terminal_id not in terminal_keys:
                raise ValueError(f"Alert references unknown terminal: {terminal_id}")
            if terminal_id not in route_terminals[route_id]:
                raise ValueError(
                    f"Terminal {terminal_id} is not an endpoint of route {route_id}"
                )
            terminal_key = terminal_keys[terminal_id]

        event_timestamp = _as_utc(record.get("event_timestamp"), "event_timestamp")
        details = record.get("details", {})
        if not isinstance(details, Mapping):
            raise ValueError("Alert details must be a mapping")
        try:
            serialized_details = json.dumps(details, allow_nan=False)
        except (TypeError, ValueError) as error:
            raise ValueError("Alert details must contain valid JSON values") from error

        cursor.execute(
            _UPSERT_ALERT,
            (
                alert_id,
                alert_type,
                bus_keys[bus_id],
                route_keys[route_id],
                terminal_key,
                _upsert_date(cursor, event_timestamp.date()),
                _upsert_time(cursor, event_timestamp.time()),
                event_timestamp,
                record.get("source_message_id"),
                serialized_details,
            ),
        )
        count += 1
    return count


def _upsert_date(cursor: Any, value: date) -> int:
    iso_calendar = value.isocalendar()
    date_key = int(value.strftime("%Y%m%d"))
    cursor.execute(
        _UPSERT_DATE,
        (
            date_key,
            value,
            value.isoweekday(),
            value.day,
            iso_calendar.week,
            value.month,
            (value.month - 1) // 3 + 1,
            value.year,
        ),
    )
    return date_key


def _upsert_time(cursor: Any, value: time) -> int:
    minute_time = value.replace(second=0, microsecond=0, tzinfo=None)
    time_key = minute_time.hour * 100 + minute_time.minute
    cursor.execute(
        _UPSERT_TIME,
        (
            time_key,
            minute_time,
            minute_time.hour,
            minute_time.minute,
            minute_time.hour * 60 + minute_time.minute,
        ),
    )
    return time_key


def _nullable_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _nullable_integer(value: Any) -> int | None:
    number = _nullable_number(value)
    if number is None:
        return None
    if not number.is_integer():
        raise ValueError(f"Expected an integer telemetry value, got {value}")
    return int(number)


def _required_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _as_utc(value: datetime, field: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{field} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must include a timezone")
    return value.astimezone(timezone.utc)
