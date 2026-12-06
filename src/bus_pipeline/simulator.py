"""Publish live fleet telemetry or a deterministic clean smoke message."""

from __future__ import annotations

import copy
import json
import math
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt

if __package__:
    from .data_quality import DIRTY_TYPES, DISPOSITIONS
else:
    from data_quality import DIRTY_TYPES, DISPOSITIONS


BUS_COUNT = 20
MALANG_TIMEZONE = timezone(timedelta(hours=7))


@dataclass(frozen=True)
class RouteGeometry:
    points: tuple[tuple[float, float], ...]
    cycle_duration_seconds: int


@dataclass(frozen=True)
class BusSchedule:
    bus_id: str
    route_id: str
    first_departure_seconds: int
    service_end_seconds: int
    repeat_interval_seconds: int


@dataclass(frozen=True)
class DirtyDataConfig:
    """Configuration for deterministic dirty-data injection."""

    seed: int = 42
    rate_per_type: float = 0.0

    def __post_init__(self) -> None:
        if not 0.0 <= self.rate_per_type <= 0.25:
            raise ValueError("rate_per_type must be between 0.0 and 0.25")


class DirtyDataInjector:
    """Injects reproducible dirty telemetry and tracks per-type counts."""

    def __init__(self, config: DirtyDataConfig) -> None:
        self.config = config
        self._rng = random.Random(config.seed)
        self._injected_counts: dict[str, int] = {
            dirty_type: 0 for dirty_type in DIRTY_TYPES
        }
        self._last_clean_by_bus: dict[str, dict[str, object]] = {}

    @property
    def injected_counts(self) -> dict[str, int]:
        return dict(self._injected_counts)

    def apply(
        self, messages: list[dict[str, object]], tick: int
    ) -> tuple[list[dict[str, object]], dict[str, int]]:
        delta_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
        rate = self.config.rate_per_type
        if rate <= 0.0:
            return messages, delta_counts

        output: list[dict[str, object]] = []
        for message in messages:
            bus_id = str(message["vehicle_id"])
            roll = self._rng.random()
            if roll < rate:
                mutated = copy.deepcopy(message)
                data = mutated["data"]
                assert isinstance(data, dict)
                if tick % 2 == 0:
                    data["lat"] = None
                    data["lon"] = None
                else:
                    data["lat"] = 0.0
                    data["lon"] = 0.0
                output.append(mutated)
                self._injected_counts["missing_coordinates"] += 1
                delta_counts["missing_coordinates"] += 1
            elif roll < 2 * rate:
                mutated = copy.deepcopy(message)
                data = mutated["data"]
                assert isinstance(data, dict)
                data["lat"] = float(data["lat"]) + 0.05
                output.append(mutated)
                self._injected_counts["gps_jump"] += 1
                delta_counts["gps_jump"] += 1
            elif roll < 3 * rate and bus_id in self._last_clean_by_bus:
                duplicate = copy.deepcopy(self._last_clean_by_bus[bus_id])
                output.append(duplicate)
                self._injected_counts["duplicate"] += 1
                delta_counts["duplicate"] += 1
            elif roll < 4 * rate:
                mutated = copy.deepcopy(message)
                event_time = datetime.fromisoformat(str(mutated["timestamp"]))
                mutated["timestamp"] = (
                    event_time - timedelta(seconds=180)
                ).isoformat()
                mutated["message_id"] = f"{mutated['message_id']}-late"
                output.append(mutated)
                self._injected_counts["late_out_of_order"] += 1
                delta_counts["late_out_of_order"] += 1
            else:
                self._last_clean_by_bus[bus_id] = copy.deepcopy(message)
                output.append(message)

        return output, delta_counts


def sample_message() -> dict[str, object]:
    return {
        "message_id": "smoke-bus-001",
        "device_id": "GPS-001",
        "device_type": "telematics",
        "vehicle_id": "BUS-001",
        "route_id": "MLG-01",
        "timestamp": datetime(2026, 11, 27, 8, 0, tzinfo=timezone.utc).isoformat(),
        "data": {
            "lat": -8.02645,
            "lon": 112.644268,
            "speed_kmh": 24.0,
            "heading": 90.0,
            "passengers_in": 3,
            "passengers_out": 0,
            "occupancy": 3,
        },
    }


def connect(client: mqtt.Client, host: str, port: int) -> None:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            client.connect(host, port, keepalive=30)
            return
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Could not connect to MQTT broker at {host}:{port}")


def position_on_corridor(
    route: RouteGeometry, elapsed_seconds: int
) -> tuple[float, float, float, float]:
    segments = []
    for start, end in zip(route.points, route.points[1:]):
        segment_distance = distance_meters(start, end)
        if segment_distance > 0:
            segments.append((start, end, segment_distance))

    route_distance = sum(segment[2] for segment in segments)
    if route_distance == 0:
        raise ValueError("A route geometry must have a non-zero length")

    target_distance = (
        elapsed_seconds % route.cycle_duration_seconds
    ) * route_distance / route.cycle_duration_seconds
    distance_before_segment = 0.0
    for start, end, segment_distance in segments:
        if target_distance <= distance_before_segment + segment_distance:
            fraction = (
                target_distance - distance_before_segment
            ) / segment_distance
            break
        distance_before_segment += segment_distance
    else:
        start, end, segment_distance = segments[-1]
        fraction = 1.0

    latitude = start[0] + (end[0] - start[0]) * fraction
    longitude = start[1] + (end[1] - start[1]) * fraction
    heading = math.degrees(
        math.atan2(
            (end[1] - start[1]) * math.cos(math.radians(latitude)),
            end[0] - start[0],
        )
    ) % 360
    speed_kmh = route_distance * 3.6 / route.cycle_duration_seconds
    return latitude, longitude, heading, speed_kmh


def distance_meters(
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
    return 2 * 6_371_000 * math.atan2(
        math.sqrt(haversine), math.sqrt(1 - haversine)
    )


def load_fleet() -> tuple[dict[str, RouteGeometry], tuple[BusSchedule, ...]]:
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
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT routes.route_id, routes.road_geometry_json,
                       routes.cycle_duration_minutes, bus_schedules.bus_id,
                       TIME_TO_SEC(bus_schedules.first_departure_time),
                       TIME_TO_SEC(bus_schedules.service_end_time),
                       bus_schedules.repeat_interval_minutes,
                       bus_schedules.terminal_dwell_minutes
                FROM routes
                LEFT JOIN bus_schedules
                    ON bus_schedules.route_id = routes.route_id
                ORDER BY routes.route_id, bus_schedules.bus_id
                """
            )
            rows = cursor.fetchall()
    finally:
        connection.close()

    routes: dict[str, RouteGeometry] = {}
    schedules = []
    for (
        route_id,
        geometry_json,
        cycle_duration_minutes,
        bus_id,
        first_departure_seconds,
        service_end_seconds,
        repeat_interval_minutes,
        terminal_dwell_minutes,
    ) in rows:
        if route_id not in routes:
            points = tuple(
                (float(latitude), float(longitude))
                for longitude, latitude in json.loads(geometry_json)
            )
            if len(points) < 3 or distance_meters(points[0], points[-1]) > 50:
                raise RuntimeError(
                    f"MySQL route {route_id} must have a closed road geometry"
                )
            cycle_duration_seconds = int(cycle_duration_minutes) * 60
            if cycle_duration_seconds <= 0:
                raise RuntimeError(
                    f"MySQL route {route_id} has an invalid cycle duration"
                )
            routes[route_id] = RouteGeometry(points, cycle_duration_seconds)

        if bus_id is None:
            raise RuntimeError(f"MySQL route {route_id} has no bus schedules")

        repeat_interval_seconds = int(repeat_interval_minutes) * 60
        minimum_interval = (
            routes[route_id].cycle_duration_seconds
            + int(terminal_dwell_minutes) * 60
        )
        if repeat_interval_seconds < minimum_interval:
            raise RuntimeError(
                f"Bus {bus_id} is scheduled before its route cycle can finish"
            )
        schedules.append(
            BusSchedule(
                bus_id=bus_id,
                route_id=route_id,
                first_departure_seconds=int(first_departure_seconds),
                service_end_seconds=int(service_end_seconds),
                repeat_interval_seconds=repeat_interval_seconds,
            )
        )

    expected_routes = {"MLG-01", "MLG-02"}
    expected_buses = {f"BUS-{number:03d}" for number in range(1, BUS_COUNT + 1)}
    if set(routes) != expected_routes:
        raise RuntimeError("MySQL must define the two Trans Jatim Malang routes")
    if {schedule.bus_id for schedule in schedules} != expected_buses:
        raise RuntimeError("MySQL schedules must cover BUS-001 through BUS-020")
    if any(
        sum(schedule.route_id == route_id for schedule in schedules) != 10
        for route_id in expected_routes
    ):
        raise RuntimeError("Each MySQL route must schedule ten buses")

    return routes, tuple(schedules)


def scheduled_elapsed_seconds(
    schedule: BusSchedule,
    route: RouteGeometry,
    timestamp: datetime,
) -> int | None:
    local_time = timestamp.astimezone(MALANG_TIMEZONE)
    current_seconds = (
        local_time.hour * 3600 + local_time.minute * 60 + local_time.second
    )
    first_departure = schedule.first_departure_seconds
    service_end = schedule.service_end_seconds

    if current_seconds < first_departure:
        return None
    if current_seconds <= service_end:
        elapsed = (current_seconds - first_departure) % schedule.repeat_interval_seconds
        return elapsed if elapsed < route.cycle_duration_seconds else None

    last_departure = first_departure + (
        (service_end - first_departure) // schedule.repeat_interval_seconds
    ) * schedule.repeat_interval_seconds
    elapsed = current_seconds - last_departure
    return elapsed if 0 <= elapsed < route.cycle_duration_seconds else None


def fleet_messages(
    tick: int,
    timestamp: datetime,
    routes: dict[str, RouteGeometry],
    schedules: tuple[BusSchedule, ...],
    dirty_injector: DirtyDataInjector | None = None,
) -> list[dict[str, object]]:
    if len(schedules) != BUS_COUNT:
        raise ValueError(f"Expected schedules for {BUS_COUNT} buses")

    messages = []
    for bus_number, schedule in enumerate(
        sorted(schedules, key=lambda item: item.bus_id), start=1
    ):
        route = routes[schedule.route_id]
        elapsed_seconds = scheduled_elapsed_seconds(schedule, route, timestamp)
        if elapsed_seconds is None:
            latitude, longitude = route.points[0]
            heading = 0.0
            speed_kmh = 0.0
        else:
            latitude, longitude, heading, speed_kmh = position_on_corridor(
                route, elapsed_seconds
            )
        occupancy = (bus_number * 3) % 41
        messages.append(
            {
                "message_id": (
                    f"{schedule.bus_id}-{int(timestamp.timestamp() * 1_000_000)}-{tick}"
                ),
                "device_id": f"GPS-{bus_number:03d}",
                "device_type": "telematics",
                "vehicle_id": schedule.bus_id,
                "route_id": schedule.route_id,
                "timestamp": timestamp.isoformat(),
                "data": {
                    "lat": latitude,
                    "lon": longitude,
                    "speed_kmh": speed_kmh,
                    "heading": heading,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": occupancy,
                },
            }
        )
    if dirty_injector is not None:
        messages, _ = dirty_injector.apply(messages, tick)
    return messages


def publish_messages(
    client: mqtt.Client, messages: list[dict[str, object]], retain: bool
) -> None:
    pending = []
    for message in messages:
        topic = f"buses/{message['vehicle_id']}/telemetry"
        result = client.publish(
            topic,
            json.dumps(message, separators=(",", ":")),
            qos=1,
            retain=retain,
        )
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed with result {result.rc}")
        pending.append(result)

    for result in pending:
        result.wait_for_publish(timeout=15)


def record_injected_counts(counts: dict[str, int]) -> bool:
    if not any(counts.values()):
        return True
    import psycopg

    try:
        with psycopg.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            dbname=os.getenv("POSTGRES_DB", "pid"),
            user=os.getenv("POSTGRES_USER", "pid"),
            password=os.getenv("POSTGRES_PASSWORD", "change-me"),
            connect_timeout=3,
        ) as connection:
            with connection.cursor() as cursor:
                for dirty_type, count in counts.items():
                    if count <= 0:
                        continue
                    cursor.execute(
                        """
                        INSERT INTO data_quality_counts (
                            dirty_type, disposition, injected_count, updated_at
                        ) VALUES (%s, %s, %s, NOW())
                        ON CONFLICT (dirty_type) DO UPDATE SET
                            injected_count = data_quality_counts.injected_count
                                + EXCLUDED.injected_count,
                            updated_at = NOW()
                        """,
                        (dirty_type, DISPOSITIONS[dirty_type], count),
                    )
            connection.commit()
        return True
    except psycopg.Error:
        return False


def main() -> None:
    host = os.getenv("MQTT_HOST", "localhost")
    port = int(os.getenv("MQTT_PORT", "1883"))
    mode = os.getenv("SIMULATOR_MODE", "once")
    if mode not in ("once", "live"):
        raise ValueError(f"Unsupported SIMULATOR_MODE: {mode}")
    routes, schedules = load_fleet() if mode == "live" else ({}, ())
    dirty_rate = float(os.getenv("DIRTY_RATE", "0.0"))
    dirty_seed = int(os.getenv("DIRTY_SEED", "42"))
    dirty_injector = (
        DirtyDataInjector(DirtyDataConfig(seed=dirty_seed, rate_per_type=dirty_rate))
        if dirty_rate > 0.0
        else None
    )
    pending_injected = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="pid-c05-bus-simulator",
    )
    connect(client, host, port)
    client.loop_start()
    try:
        if mode == "once":
            publish_messages(client, [sample_message()], retain=True)
            return

        tick = 0
        next_tick = time.monotonic()
        while True:
            messages = fleet_messages(
                tick,
                datetime.now(timezone.utc),
                routes,
                schedules,
            )
            if dirty_injector is not None:
                messages, delta = dirty_injector.apply(messages, tick)
                for dirty_type, count in delta.items():
                    pending_injected[dirty_type] += count
                if any(pending_injected.values()) and record_injected_counts(
                    pending_injected
                ):
                    pending_injected = {
                        dirty_type: 0 for dirty_type in DIRTY_TYPES
                    }
            publish_messages(
                client,
                messages,
                retain=False,
            )
            tick += 1
            next_tick += 1
            time.sleep(max(0, next_tick - time.monotonic()))
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
