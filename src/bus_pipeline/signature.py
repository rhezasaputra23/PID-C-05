"""Deterministic stop-visit and route-deviation detection."""

from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping


GEOFENCE_RADIUS_METERS = 50.0
ROUTE_DEVIATION_METERS = 200.0
LATE_ARRIVAL_SECONDS = 5 * 60
MISSED_STOP_SECONDS = 10 * 60
MALANG_TIMEZONE = timezone(timedelta(hours=7))


@dataclass(frozen=True)
class RouteStop:
    stop_id: str
    name: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class ScheduledVisit:
    stop_id: str
    sequence: int
    arrival_offset_seconds: int


@dataclass(frozen=True)
class SignatureRoute:
    route_id: str
    geometry: tuple[tuple[float, float], ...]
    cycle_duration_seconds: int
    visits: tuple[ScheduledVisit, ...]


@dataclass(frozen=True)
class BusSchedule:
    bus_id: str
    route_id: str
    first_departure_seconds: int
    service_end_seconds: int
    repeat_interval_seconds: int


@dataclass(frozen=True)
class SignatureCatalog:
    routes: Mapping[str, SignatureRoute]
    stops_by_route: Mapping[str, tuple[RouteStop, ...]]
    schedules: Mapping[str, BusSchedule]


@dataclass(frozen=True)
class SignatureState:
    initialized: bool = False
    active_stop_id: str | None = None
    last_reading_time: datetime | None = None
    deviation_readings: int = 0
    deviation_active: bool = False


@dataclass(frozen=True)
class StopEvent:
    message_id: str
    bus_id: str
    route_id: str
    stop_id: str
    stop_name: str
    event_type: str
    event_time: datetime
    latitude: float
    longitude: float
    scheduled_time: datetime | None = None
    delay_seconds: int | None = None


@dataclass(frozen=True)
class SignatureAlert:
    alert_key: str
    message_id: str
    bus_id: str
    route_id: str
    alert_type: str
    event_time: datetime
    stop_id: str | None
    observed_value: float
    threshold_value: float
    details: Mapping[str, object]


@dataclass(frozen=True)
class SignatureResult:
    state: SignatureState
    events: tuple[StopEvent, ...] = ()
    alerts: tuple[SignatureAlert, ...] = ()
    resolved_alerts: tuple[str, ...] = ()


def haversine_distance_meters(
    first: tuple[float, float], second: tuple[float, float]
) -> float:
    latitude_delta = math.radians(second[0] - first[0])
    longitude_delta = math.radians(second[1] - first[1])
    first_latitude = math.radians(first[0])
    second_latitude = math.radians(second[0])
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(first_latitude)
        * math.cos(second_latitude)
        * math.sin(longitude_delta / 2) ** 2
    )
    haversine = max(0.0, min(1.0, haversine))
    return 2 * 6_371_000 * math.atan2(
        math.sqrt(haversine), math.sqrt(1 - haversine)
    )


def distance_to_route_meters(
    point: tuple[float, float], geometry: tuple[tuple[float, float], ...]
) -> float:
    if len(geometry) < 2:
        raise ValueError("A route corridor requires at least two geometry points")

    longitude_scale = 111_320 * math.cos(math.radians(point[0]))
    latitude_scale = 110_574
    nearest_distance = math.inf
    for start, end in zip(geometry, geometry[1:]):
        start_x = (start[1] - point[1]) * longitude_scale
        start_y = (start[0] - point[0]) * latitude_scale
        end_x = (end[1] - point[1]) * longitude_scale
        end_y = (end[0] - point[0]) * latitude_scale
        segment_x = end_x - start_x
        segment_y = end_y - start_y
        segment_length_squared = segment_x**2 + segment_y**2
        if segment_length_squared == 0:
            fraction = 0.0
        else:
            fraction = max(
                0.0,
                min(
                    1.0,
                    -(
                        start_x * segment_x + start_y * segment_y
                    )
                    / segment_length_squared,
                ),
            )
        distance = math.hypot(
            start_x + fraction * segment_x,
            start_y + fraction * segment_y,
        )
        nearest_distance = min(nearest_distance, distance)
    return nearest_distance


def evaluate_position(
    message: Mapping[str, object],
    catalog: SignatureCatalog,
    state: SignatureState,
) -> SignatureResult:
    data = message.get("data")
    if not isinstance(data, Mapping):
        raise ValueError("Telemetry data must be an object")

    try:
        message_id = str(message["message_id"])
        bus_id = str(message["vehicle_id"])
        route_id = str(message["route_id"])
        event_time = datetime.fromisoformat(
            str(message["timestamp"]).replace("Z", "+00:00")
        )
        latitude = float(data["lat"])
        longitude = float(data["lon"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("Telemetry is missing valid signature fields") from error

    if event_time.tzinfo is None:
        raise ValueError("Telemetry timestamps must include a timezone")
    if not (
        math.isfinite(latitude)
        and math.isfinite(longitude)
        and -90 <= latitude <= 90
        and -180 <= longitude <= 180
    ):
        return SignatureResult(state)
    if state.last_reading_time is not None and event_time <= state.last_reading_time:
        return SignatureResult(state)

    schedule = catalog.schedules.get(bus_id)
    route = catalog.routes.get(route_id)
    if schedule is None or route is None or schedule.route_id != route_id:
        return SignatureResult(state)

    point = (latitude, longitude)
    stops = catalog.stops_by_route.get(route_id, ())
    nearest_stop = _nearest_stop(point, stops)
    events: list[StopEvent] = []
    alerts: list[SignatureAlert] = []
    resolved_alerts: tuple[str, ...] = ()

    # The first fix seeds geofence state; it cannot prove an arrival transition.
    if state.initialized:
        if state.active_stop_id != (nearest_stop.stop_id if nearest_stop else None):
            previous_stop = next(
                (
                    stop
                    for stop in stops
                    if stop.stop_id == state.active_stop_id
                ),
                None,
            )
            if previous_stop is not None:
                events.append(
                    _stop_event(
                        message_id,
                        bus_id,
                        route_id,
                        previous_stop,
                        "departure",
                        event_time,
                        point,
                    )
                )
            if nearest_stop is not None:
                scheduled_time = _scheduled_arrival_time(
                    event_time, schedule, route, nearest_stop.stop_id
                )
                delay_duration = (
                    (event_time - scheduled_time).total_seconds()
                    if scheduled_time is not None
                    else None
                )
                delay_seconds = (
                    int(delay_duration) if delay_duration is not None else None
                )
                events.append(
                    _stop_event(
                        message_id,
                        bus_id,
                        route_id,
                        nearest_stop,
                        "arrival",
                        event_time,
                        point,
                        scheduled_time,
                        delay_seconds,
                    )
                )
                if (
                    delay_duration is not None
                    and delay_duration > LATE_ARRIVAL_SECONDS
                ):
                    alerts.append(
                        SignatureAlert(
                            alert_key=f"late:{message_id}:{nearest_stop.stop_id}",
                            message_id=message_id,
                            bus_id=bus_id,
                            route_id=route_id,
                            alert_type="late_arrival",
                            event_time=event_time,
                            stop_id=nearest_stop.stop_id,
                            observed_value=delay_duration,
                            threshold_value=float(LATE_ARRIVAL_SECONDS),
                            details={
                                "delay_seconds": round(delay_duration),
                                "scheduled_time": scheduled_time.isoformat(),
                            },
                        )
                    )

    distance_from_route = distance_to_route_meters(point, route.geometry)
    if distance_from_route > ROUTE_DEVIATION_METERS:
        deviation_readings = min(state.deviation_readings + 1, 2)
        deviation_active = state.deviation_active or deviation_readings >= 2
        if deviation_active and not state.deviation_active:
            alerts.append(
                SignatureAlert(
                    alert_key=f"deviation:{bus_id}:{message_id}",
                    message_id=message_id,
                    bus_id=bus_id,
                    route_id=route_id,
                    alert_type="route_deviation",
                    event_time=event_time,
                    stop_id=None,
                    observed_value=distance_from_route,
                    threshold_value=ROUTE_DEVIATION_METERS,
                    details={
                        "distance_meters": round(distance_from_route, 1),
                        "consecutive_readings": deviation_readings,
                    },
                )
            )
        resolved_alerts = ()
    else:
        deviation_readings = 0
        deviation_active = False
        if state.deviation_active:
            resolved_alerts = ("route_deviation",)

    return SignatureResult(
        state=SignatureState(
            initialized=True,
            active_stop_id=nearest_stop.stop_id if nearest_stop else None,
            last_reading_time=event_time,
            deviation_readings=deviation_readings,
            deviation_active=deviation_active,
        ),
        events=tuple(events),
        alerts=tuple(alerts),
        resolved_alerts=resolved_alerts,
    )


def detect_missed_stops(
    message_id: str,
    bus_id: str,
    route_id: str,
    event_time: datetime,
    catalog: SignatureCatalog,
    recorded_stop_keys: set[tuple[str, datetime]],
) -> tuple[tuple[StopEvent, ...], tuple[SignatureAlert, ...]]:
    """Detect scheduled stops unvisited more than 10 minutes after schedule."""
    schedule = catalog.schedules.get(bus_id)
    route = catalog.routes.get(route_id)
    if schedule is None or route is None or schedule.route_id != route_id:
        return (), ()

    trip_start = _latest_trip_start(
        event_time, schedule, route.cycle_duration_seconds
    )
    if trip_start is None:
        return (), ()

    stops_by_id = {
        stop.stop_id: stop for stop in catalog.stops_by_route.get(route_id, ())
    }
    missed_events: list[StopEvent] = []
    missed_alerts: list[SignatureAlert] = []
    for visit in route.visits:
        if visit.sequence <= 1:
            continue
        scheduled_time = trip_start + timedelta(seconds=visit.arrival_offset_seconds)
        delay_duration = (event_time - scheduled_time).total_seconds()
        if delay_duration <= MISSED_STOP_SECONDS:
            continue
        if (visit.stop_id, scheduled_time) in recorded_stop_keys:
            continue
        stop = stops_by_id.get(visit.stop_id)
        if stop is None:
            continue

        delay_seconds = int(delay_duration)
        missed_events.append(
            _stop_event(
                message_id,
                bus_id,
                route_id,
                stop,
                "missed",
                event_time,
                (stop.latitude, stop.longitude),
                scheduled_time,
                delay_seconds,
            )
        )
        missed_alerts.append(
            SignatureAlert(
                alert_key=f"missed:{bus_id}:{stop.stop_id}:{scheduled_time.isoformat()}",
                message_id=message_id,
                bus_id=bus_id,
                route_id=route_id,
                alert_type="missed_stop",
                event_time=event_time,
                stop_id=stop.stop_id,
                observed_value=delay_duration,
                threshold_value=float(MISSED_STOP_SECONDS),
                details={
                    "delay_seconds": delay_seconds,
                    "scheduled_time": scheduled_time.isoformat(),
                },
            )
        )
    return tuple(missed_events), tuple(missed_alerts)


def _nearest_stop(
    point: tuple[float, float], stops: tuple[RouteStop, ...]
) -> RouteStop | None:
    nearest: RouteStop | None = None
    nearest_distance = GEOFENCE_RADIUS_METERS
    for stop in stops:
        distance = haversine_distance_meters(
            point, (stop.latitude, stop.longitude)
        )
        if distance <= nearest_distance:
            nearest = stop
            nearest_distance = distance
    return nearest


def _stop_event(
    message_id: str,
    bus_id: str,
    route_id: str,
    stop: RouteStop,
    event_type: str,
    event_time: datetime,
    point: tuple[float, float],
    scheduled_time: datetime | None = None,
    delay_seconds: int | None = None,
) -> StopEvent:
    return StopEvent(
        message_id=message_id,
        bus_id=bus_id,
        route_id=route_id,
        stop_id=stop.stop_id,
        stop_name=stop.name,
        event_type=event_type,
        event_time=event_time,
        latitude=point[0],
        longitude=point[1],
        scheduled_time=scheduled_time,
        delay_seconds=delay_seconds,
    )


def _scheduled_arrival_time(
    event_time: datetime,
    schedule: BusSchedule,
    route: SignatureRoute,
    stop_id: str,
) -> datetime | None:
    trip_start = _latest_trip_start(
        event_time, schedule, route.cycle_duration_seconds
    )
    if trip_start is None:
        return None

    scheduled_visits = [
        trip_start + timedelta(seconds=visit.arrival_offset_seconds)
        for visit in route.visits
        if visit.stop_id == stop_id and visit.sequence > 1
    ]
    if not scheduled_visits:
        return None
    return min(scheduled_visits, key=lambda scheduled: abs(event_time - scheduled))


def _latest_trip_start(
    event_time: datetime, schedule: BusSchedule, cycle_duration_seconds: int
) -> datetime | None:
    local_time = event_time.astimezone(MALANG_TIMEZONE)
    today = local_time.date()
    start = _day_time(today, schedule.first_departure_seconds)
    end = _day_time(today, schedule.service_end_seconds)

    if local_time < start:
        previous_day = today - timedelta(days=1)
        previous_start = _day_time(previous_day, schedule.first_departure_seconds)
        previous_end = _day_time(previous_day, schedule.service_end_seconds)
        last_departure = _last_departure(previous_start, previous_end, schedule)
        elapsed = (local_time - last_departure).total_seconds()
        if 0 <= elapsed <= cycle_duration_seconds:
            return last_departure
        return None

    if local_time <= end:
        elapsed = (local_time - start).total_seconds()
        interval_count = int(elapsed // schedule.repeat_interval_seconds)
        return start + timedelta(
            seconds=interval_count * schedule.repeat_interval_seconds
        )

    last_departure = _last_departure(start, end, schedule)
    elapsed = (local_time - last_departure).total_seconds()
    if 0 <= elapsed <= cycle_duration_seconds:
        return last_departure
    return None


def _last_departure(
    first_departure: datetime, service_end: datetime, schedule: BusSchedule
) -> datetime:
    service_duration = (service_end - first_departure).total_seconds()
    interval_count = int(service_duration // schedule.repeat_interval_seconds)
    return first_departure + timedelta(
        seconds=interval_count * schedule.repeat_interval_seconds
    )


def _day_time(day: date, seconds_after_midnight: int) -> datetime:
    return datetime.combine(day, time(), tzinfo=MALANG_TIMEZONE) + timedelta(
        seconds=seconds_after_midnight
    )


def read_signature_schema() -> str:
    resolved = Path(__file__).resolve()
    for parent in (resolved.parents[1], resolved.parents[2]):
        candidate = parent / "database" / "signature.sql"
        if candidate.exists():
            return candidate.read_text(encoding="utf-8")
    raise FileNotFoundError("Could not locate database/signature.sql")


def ensure_signature_schema(connection: Any) -> None:
    with connection.cursor() as cursor:
        for statement in read_signature_schema().split(";"):
            if statement.strip():
                cursor.execute(statement)


def load_signature_catalog() -> SignatureCatalog:
    import mysql.connector as mysql

    connection = mysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "pid"),
        password=os.getenv("MYSQL_PASSWORD", "change-me"),
        database=os.getenv("MYSQL_DATABASE", "pid"),
        connection_timeout=10,
    )
    try:
        with connection.cursor(dictionary=True) as cursor:
            cursor.execute(
                """
                SELECT route_id, road_geometry_json, cycle_duration_minutes
                FROM routes
                ORDER BY route_id
                """
            )
            route_rows = cursor.fetchall()
            cursor.execute(
                """
                SELECT route_stops.route_id, route_stops.stop_id,
                       stops.stop_name, stops.latitude, stops.longitude,
                       route_stops.stop_sequence,
                       route_stops.travel_minutes_from_previous
                FROM route_stops
                JOIN stops ON stops.stop_id = route_stops.stop_id
                ORDER BY route_stops.route_id, route_stops.stop_sequence
                """
            )
            stop_rows = cursor.fetchall()
            cursor.execute(
                """
                SELECT bus_id, route_id,
                       TIME_TO_SEC(first_departure_time) AS first_departure_seconds,
                       TIME_TO_SEC(service_end_time) AS service_end_seconds,
                       repeat_interval_minutes
                FROM bus_schedules
                ORDER BY bus_id
                """
            )
            schedule_rows = cursor.fetchall()
    finally:
        connection.close()

    stops_by_route: dict[str, list[RouteStop]] = {}
    visits_by_route: dict[str, list[ScheduledVisit]] = {}
    cumulative_seconds: dict[str, int] = {}
    for row in stop_rows:
        route_id = str(row["route_id"])
        stop_id = str(row["stop_id"])
        route_stops = stops_by_route.setdefault(route_id, [])
        if all(stop.stop_id != stop_id for stop in route_stops):
            route_stops.append(
                RouteStop(
                    stop_id=stop_id,
                    name=str(row["stop_name"]),
                    latitude=float(row["latitude"]),
                    longitude=float(row["longitude"]),
                )
            )
        offset = cumulative_seconds.get(route_id, 0) + int(
            row["travel_minutes_from_previous"]
        ) * 60
        cumulative_seconds[route_id] = offset
        visits_by_route.setdefault(route_id, []).append(
            ScheduledVisit(
                stop_id=stop_id,
                sequence=int(row["stop_sequence"]),
                arrival_offset_seconds=offset,
            )
        )

    routes: dict[str, SignatureRoute] = {}
    for row in route_rows:
        route_id = str(row["route_id"])
        cycle_duration_seconds = int(row["cycle_duration_minutes"]) * 60
        if cumulative_seconds.get(route_id) != cycle_duration_seconds:
            raise RuntimeError(
                f"MySQL stop times for {route_id} do not match its route cycle"
            )
        points = tuple(
            (float(latitude), float(longitude))
            for longitude, latitude in json.loads(row["road_geometry_json"])
        )
        if len(points) < 2:
            raise RuntimeError(f"MySQL route {route_id} has no usable geometry")
        routes[route_id] = SignatureRoute(
            route_id=route_id,
            geometry=points,
            cycle_duration_seconds=cycle_duration_seconds,
            visits=tuple(visits_by_route.get(route_id, ())),
        )

    schedules = {
        str(row["bus_id"]): BusSchedule(
            bus_id=str(row["bus_id"]),
            route_id=str(row["route_id"]),
            first_departure_seconds=int(row["first_departure_seconds"]),
            service_end_seconds=int(row["service_end_seconds"]),
            repeat_interval_seconds=int(row["repeat_interval_minutes"]) * 60,
        )
        for row in schedule_rows
    }
    if set(routes) != {"MLG-01", "MLG-02"}:
        raise RuntimeError("MySQL must define both Trans Jatim Malang routes")
    if len(schedules) != 20:
        raise RuntimeError("MySQL must define schedules for all 20 buses")
    if set(stops_by_route) != set(routes):
        raise RuntimeError("MySQL route stops must cover both master routes")
    if any(schedule.route_id not in routes for schedule in schedules.values()):
        raise RuntimeError("MySQL bus schedules reference an unknown route")
    if any(
        sum(schedule.route_id == route_id for schedule in schedules.values()) != 10
        for route_id in routes
    ):
        raise RuntimeError("Each MySQL route must schedule ten buses")
    if any(
        schedule.repeat_interval_seconds
        < routes[schedule.route_id].cycle_duration_seconds
        for schedule in schedules.values()
    ):
        raise RuntimeError("MySQL bus schedules overlap their route cycle")

    return SignatureCatalog(
        routes=routes,
        stops_by_route={
            route_id: tuple(stops) for route_id, stops in stops_by_route.items()
        },
        schedules=schedules,
    )
