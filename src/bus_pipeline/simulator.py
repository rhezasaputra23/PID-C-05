"""Publish deterministic, route-following telemetry for the Malang bus fleet."""

from __future__ import annotations

import json
import os
import random
import signal
import time
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from typing import Any
from uuid import UUID, uuid4, uuid5

import paho.mqtt.client as mqtt
from pymongo import MongoClient


ROOT = Path(__file__).resolve().parents[1]
ROUTES_DIR = Path(os.getenv("ROUTES_DIR", ROOT / "data" / "routes"))
STOP = Event()


def _load_json(name: str) -> dict[str, Any]:
    with (ROUTES_DIR / name).open(encoding="utf-8") as file:
        return json.load(file)


def load_fleet() -> list[dict[str, Any]]:
    schedules = _load_json("schedules.json")["schedules"]
    route_paths = {
        item["route_id"]: item for item in _load_json("route_paths.json")["route_paths"]
    }
    fleet = []
    for schedule in schedules:
        paths = route_paths[schedule["route_id"]]
        outbound = paths["outbound"]["geometry"]["coordinates"]
        returning = paths["return"]["geometry"]["coordinates"]
        coordinates = (
            outbound + returning[1:]
        )
        cumulative_distances = [0.0]
        for start, end in zip(coordinates, coordinates[1:]):
            cumulative_distances.append(
                cumulative_distances[-1]
                + _distance_m(start[1], start[0], end[1], end[0])
            )
        fleet.append(
            {
                **schedule,
                "coordinates": coordinates,
                "cumulative_distances": cumulative_distances,
                "total_distance_m": cumulative_distances[-1],
                "outbound_coordinates": outbound,
                "return_coordinates": returning,
                "outbound_distance_m": _path_distance(outbound),
                "return_distance_m": _path_distance(returning),
                "start_coordinate": outbound[0],
                "end_coordinate": outbound[-1],
            }
        )
    return fleet


def _interpolate_path(
    coordinates: list[list[float]],
    progress: float,
    cumulative_distances: list[float] | None = None,
) -> tuple[float, float]:
    """Interpolate one [longitude, latitude] point along a route geometry."""
    if len(coordinates) < 2:
        raise ValueError("A route path needs at least two coordinates")
    distances = cumulative_distances
    if distances is None:
        distances = [0.0]
        for start, end in zip(coordinates, coordinates[1:]):
            distances.append(
                distances[-1]
                + _distance_m(start[1], start[0], end[1], end[0])
            )
    target = (progress % 1.0) * distances[-1]
    index = min(bisect_left(distances, target), len(distances) - 2)
    length = distances[index + 1] - distances[index]
    fraction = 0.0 if length == 0 else (target - distances[index]) / length
    start, end = coordinates[index], coordinates[index + 1]
    longitude = start[0] + (end[0] - start[0]) * fraction
    latitude = start[1] + (end[1] - start[1]) * fraction
    return latitude, longitude


def _distance_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    from math import asin, cos, radians, sin, sqrt

    phi1, phi2 = radians(lat1), radians(lat2)
    d_phi, d_lambda = radians(lat2 - lat1), radians(lon2 - lon1)
    value = sin(d_phi / 2) ** 2 + cos(phi1) * cos(phi2) * sin(d_lambda / 2) ** 2
    return 12_742_000 * asin(sqrt(value))


def _path_distance(coordinates: list[list[float]]) -> float:
    return sum(
        _distance_m(start[1], start[0], end[1], end[0])
        for start, end in zip(coordinates, coordinates[1:])
    )


def _scheduled_position(
    bus: dict[str, Any], timestamp: datetime, cycle_seconds: float, dwell_seconds: float
) -> dict[str, Any]:
    malang_timezone = timezone(timedelta(hours=7))
    local_time = timestamp.astimezone(malang_timezone)
    departure_clock = datetime.strptime(bus["initial_departure_time"], "%H:%M").time()
    departure = datetime.combine(local_time.date(), departure_clock, tzinfo=malang_timezone)
    elapsed = max(0.0, (local_time - departure).total_seconds())
    cycle_index = int(elapsed // cycle_seconds)
    cycle_start = departure + timedelta(seconds=cycle_index * cycle_seconds)
    phase = elapsed % cycle_seconds

    travel_seconds = max(cycle_seconds - 2 * dwell_seconds, 1.0)
    outbound_seconds = travel_seconds * bus["outbound_distance_m"] / bus["total_distance_m"]
    return_seconds = travel_seconds - outbound_seconds
    outbound_arrival = cycle_start + timedelta(seconds=outbound_seconds)
    return_arrival = cycle_start + timedelta(
        seconds=outbound_seconds + dwell_seconds + return_seconds
    )

    if phase < outbound_seconds:
        latitude, longitude = _interpolate_path(
            bus["outbound_coordinates"], phase / outbound_seconds
        )
        speed_kmh = bus["outbound_distance_m"] / outbound_seconds * 3.6
        target_terminal_id = bus["end_terminal_id"]
        scheduled_arrival = outbound_arrival
    elif phase < outbound_seconds + dwell_seconds:
        endpoint = bus["end_coordinate"]
        latitude, longitude = endpoint[1], endpoint[0]
        speed_kmh = 0.0
        target_terminal_id = bus["end_terminal_id"]
        scheduled_arrival = outbound_arrival
    elif phase < outbound_seconds + dwell_seconds + return_seconds:
        return_phase = phase - outbound_seconds - dwell_seconds
        latitude, longitude = _interpolate_path(
            bus["return_coordinates"], return_phase / return_seconds
        )
        speed_kmh = bus["return_distance_m"] / return_seconds * 3.6
        target_terminal_id = bus["start_terminal_id"]
        scheduled_arrival = return_arrival
    else:
        endpoint = bus["start_coordinate"]
        latitude, longitude = endpoint[1], endpoint[0]
        speed_kmh = 0.0
        target_terminal_id = bus["start_terminal_id"]
        scheduled_arrival = return_arrival

    scheduled_visits = []
    for index in (cycle_index - 1, cycle_index):
        if index < 0:
            continue
        prior_cycle = departure + timedelta(seconds=index * cycle_seconds)
        outbound_at = prior_cycle + timedelta(seconds=outbound_seconds)
        return_at = prior_cycle + timedelta(
            seconds=outbound_seconds + dwell_seconds + return_seconds
        )
        for terminal_id, arrival_at, direction in (
            (bus["end_terminal_id"], outbound_at, "outbound"),
            (bus["start_terminal_id"], return_at, "return"),
        ):
            scheduled_visits.append(
                {
                    "visit_id": f"{bus['bus_id']}:{prior_cycle.date().isoformat()}:{index}:{terminal_id}",
                    "terminal_id": terminal_id,
                    "scheduled_arrival_at": arrival_at.astimezone(timezone.utc).isoformat(),
                    "direction": direction,
                }
            )

    return {
        "latitude": latitude,
        "longitude": longitude,
        "speed_kmh": round(speed_kmh, 2),
        "target_terminal_id": target_terminal_id,
        "trip_id": f"{bus['bus_id']}:{cycle_start.date().isoformat()}:{cycle_index}",
        "scheduled_arrival_at": scheduled_arrival.astimezone(timezone.utc).isoformat(),
        "scheduled_visits": scheduled_visits,
    }


def _probability(name: str) -> float:
    value = float(os.getenv(name, "0.01"))
    if not 0 <= value <= 1:
        raise ValueError(f"{name} must be between 0 and 1")
    return value


def main() -> None:
    mode = os.getenv("SIMULATOR_MODE", "realtime").lower()
    if mode not in {"realtime", "backfill"}:
        raise ValueError("SIMULATOR_MODE must be realtime or backfill")
    is_backfill = mode == "backfill"
    randomizer = random.Random(int(os.getenv("SIMULATOR_SEED", "505")))
    fleet = load_fleet()
    if len(fleet) != 20:
        raise RuntimeError(f"Expected 20 scheduled buses, found {len(fleet)}")

    broker = os.getenv("MQTT_HOST", "mqtt")
    port = int(os.getenv("MQTT_PORT", "1883"))
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pidc05-simulator")
    deadline = time.monotonic() + 120
    while True:
        try:
            client.connect(broker, port, keepalive=60)
            break
        except OSError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"MQTT broker unavailable at {broker}:{port}")
            time.sleep(1)
    client.loop_start()

    mongo = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10_000)
    database = mongo[os.getenv("MONGO_DATABASE", "pid")]
    manifests = database[os.getenv("MONGO_MANIFEST_COLLECTION", "data_quality_manifests")]
    backfill_end = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    backfill_days = int(os.getenv("SIMULATOR_BACKFILL_DAYS", "7"))
    if backfill_days < 1:
        raise ValueError("SIMULATOR_BACKFILL_DAYS must be at least 1")
    backfill_start = backfill_end - timedelta(days=backfill_days)
    manifest_start = (
        backfill_start
        if is_backfill
        else datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    )
    manifest_end = manifest_start + timedelta(days=1)
    existing_manifest = None if is_backfill else manifests.find_one(
        {"window_start": manifest_start, "window_end": manifest_end}
    )
    base_run_uuid = uuid4()
    run_id = (
        str(uuid5(base_run_uuid, manifest_start.date().isoformat()))
        if is_backfill
        else str(existing_manifest.get("run_id") if existing_manifest else uuid4())
    )
    injected = {
        "missing_coordinates": 0,
        "gps_jump": 0,
        "duplicate": 0,
        "late_or_out_of_order": 0,
    }
    if existing_manifest and isinstance(existing_manifest.get("injected_counts"), dict):
        for key in injected:
            injected[key] = int(existing_manifest["injected_counts"].get(key, 0))
    ticks = (
        0
        if is_backfill
        else int(existing_manifest.get("last_tick", -1)) + 1
        if existing_manifest
        else 0
    )
    rates = {
        "missing_coordinates": _probability("INJECT_MISSING_RATE"),
        "gps_jump": _probability("INJECT_GPS_JUMP_RATE"),
        "duplicate": _probability("INJECT_DUPLICATE_RATE"),
        "late_or_out_of_order": _probability("INJECT_LATE_RATE"),
    }
    tick_seconds = float(
        os.getenv(
            "BACKFILL_TICK_SECONDS" if is_backfill else "SIMULATOR_INTERVAL_SECONDS",
            "0.1" if is_backfill else "1",
        )
    )
    if tick_seconds < 0:
        raise ValueError("Simulator interval must be nonnegative")
    tick_limit = backfill_days * 24 * 60 if is_backfill else None
    occupancies = {bus["bus_id"]: randomizer.randint(0, 40) for bus in fleet}
    at_terminal = {bus["bus_id"]: False for bus in fleet}
    cycle_seconds = float(os.getenv("SIMULATOR_ROUTE_PERIOD_SECONDS", "3600"))
    dwell_seconds = float(os.getenv("SIMULATOR_TERMINAL_DWELL_SECONDS", "600"))
    if cycle_seconds <= 2 * dwell_seconds:
        raise ValueError("Route cycle must be longer than both terminal dwell periods")

    def request_stop(*_: object) -> None:
        STOP.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    try:
        while not STOP.is_set() and (tick_limit is None or ticks < tick_limit):
            timestamp = (
                backfill_start + timedelta(minutes=ticks)
                if is_backfill
                else datetime.now(timezone.utc)
            )
            if is_backfill:
                timestamp += timedelta(hours=5)
            current_manifest_start = timestamp.replace(
                hour=0, minute=0, second=0, microsecond=0
            )
            if current_manifest_start != manifest_start:
                manifest_start = current_manifest_start
                manifest_end = manifest_start + timedelta(days=1)
                injected = {key: 0 for key in injected}
                if is_backfill:
                    run_id = str(uuid5(base_run_uuid, manifest_start.date().isoformat()))
                else:
                    existing_manifest = manifests.find_one(
                        {"window_start": manifest_start, "window_end": manifest_end}
                    )
                    run_id = str(
                        existing_manifest.get("run_id") if existing_manifest else uuid4()
                    )
                    if existing_manifest:
                        for key in injected:
                            injected[key] = int(
                                existing_manifest.get("injected_counts", {}).get(key, 0)
                            )
            for bus in fleet:
                schedule_state = _scheduled_position(
                    bus, timestamp, cycle_seconds, dwell_seconds
                )
                latitude = schedule_state["latitude"]
                longitude = schedule_state["longitude"]
                start = bus["start_coordinate"]
                end = bus["end_coordinate"]
                at_terminal_now = min(
                    _distance_m(latitude, longitude, start[1], start[0]),
                    _distance_m(latitude, longitude, end[1], end[0]),
                ) <= 50
                message_id = f"{run_id}:{bus['bus_id']}:{ticks}"
                flags: list[str] = []
                if randomizer.random() < rates["missing_coordinates"]:
                    latitude = longitude = None
                    flags.append("missing_coordinates")
                if ticks > 0 and randomizer.random() < rates["gps_jump"]:
                    latitude = min(90.0, latitude + 0.02)
                    flags.append("gps_jump")
                event_time = timestamp
                safely_late = not is_backfill and (timestamp.hour != 0 or timestamp.minute > 5)
                if safely_late and ticks > 0 and randomizer.random() < rates["late_or_out_of_order"]:
                    event_time -= timedelta(minutes=5)
                    flags.append("late_or_out_of_order")

                passengers_in = passengers_out = 0
                if at_terminal_now and not at_terminal[bus["bus_id"]]:
                    current = occupancies[bus["bus_id"]]
                    passengers_out = randomizer.randint(0, min(4, current))
                    passengers_in = randomizer.randint(0, min(4, 40 - current + passengers_out))
                    occupancies[bus["bus_id"]] = current - passengers_out + passengers_in
                at_terminal[bus["bus_id"]] = at_terminal_now
                payload = {
                    "message_id": message_id,
                    "run_id": run_id,
                    "bus_id": bus["bus_id"],
                    "device_id": f"GPS-{bus['bus_id']}",
                    "route_id": bus["route_id"],
                    "trip_id": schedule_state["trip_id"],
                    "target_terminal_id": schedule_state["target_terminal_id"],
                    "scheduled_arrival_at": schedule_state["scheduled_arrival_at"],
                    "scheduled_visits": schedule_state["scheduled_visits"],
                    "timestamp": event_time.isoformat(),
                    "data": {
                        "lat": latitude,
                        "lon": longitude,
                        "speed_kmh": schedule_state["speed_kmh"],
                        "heading": 90.0,
                        "passengers_in": passengers_in,
                        "passengers_out": passengers_out,
                        "occupancy": occupancies[bus["bus_id"]],
                    },
                    "quality_flags": flags,
                }
                for flag in flags:
                    injected[flag] += 1
                client.publish(
                    f"buses/{bus['bus_id']}/telemetry",
                    json.dumps(payload, separators=(",", ":")),
                    qos=1,
                ).wait_for_publish(timeout=5)
                if randomizer.random() < rates["duplicate"]:
                    injected["duplicate"] += 1
                    client.publish(
                        f"buses/{bus['bus_id']}/telemetry",
                        json.dumps(payload, separators=(",", ":")),
                        qos=1,
                    ).wait_for_publish(timeout=5)

            manifests.update_one(
                {"window_start": manifest_start, "window_end": manifest_end},
                {"$set": {
                    "run_id": run_id,
                    "window_start": manifest_start,
                    "window_end": manifest_end,
                    "injected_counts": injected,
                    "last_tick": ticks,
                    "updated_at": datetime.now(timezone.utc),
                }},
                upsert=True,
            )
            ticks += 1
            STOP.wait(tick_seconds)
    finally:
        client.loop_stop()
        client.disconnect()
        mongo.close()


if __name__ == "__main__":
    main()
