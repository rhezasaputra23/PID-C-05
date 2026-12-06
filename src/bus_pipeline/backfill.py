"""Deterministic 7-day historical telemetry backfill generator."""

from __future__ import annotations

import json
import math
import os
import random
from bisect import bisect_right
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterator

from .data_quality import DIRTY_TYPES
from .signature import (
    MALANG_TIMEZONE,
    BusSchedule,
    RouteStop,
    SignatureCatalog,
    SignatureRoute,
    load_signature_catalog,
)
from .simulator import (
    BUS_COUNT,
    DirtyDataConfig,
    DirtyDataInjector,
    distance_meters,
)


DEFAULT_BACKFILL_DAYS = 7
DEFAULT_INTERVAL_SECONDS = 60
DEFAULT_DIRTY_RATE = 0.01
DEFAULT_DIRTY_SEED = 42
DEFAULT_TRAFFIC_SEED = 1042
PASSENGER_CAPACITY = 40


@dataclass(frozen=True)
class BackfillConfig:
    """Configuration for deterministic historical telemetry backfill."""

    days: int = DEFAULT_BACKFILL_DAYS
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS
    dirty_rate: float = DEFAULT_DIRTY_RATE
    dirty_seed: int = DEFAULT_DIRTY_SEED
    traffic_seed: int = DEFAULT_TRAFFIC_SEED
    end_time: datetime | None = None
    run_tag: str = "7d-backfill"

    def __post_init__(self) -> None:
        if self.days < 1:
            raise ValueError("days must be at least 1")
        if self.interval_seconds < 1 or 86_400 % self.interval_seconds != 0:
            raise ValueError("interval_seconds must evenly divide one day")
        if not 0.0 <= self.dirty_rate <= 0.25:
            raise ValueError("dirty_rate must be between 0.0 and 0.25")
        if self.end_time is not None and self.end_time.tzinfo is None:
            raise ValueError("end_time must be timezone-aware")

    def resolved_end_time(self) -> datetime:
        if self.end_time is not None:
            return self.end_time.astimezone(timezone.utc)
        now_utc = datetime.now(timezone.utc)
        return now_utc.replace(minute=0, second=0, microsecond=0)


@dataclass(frozen=True)
class BackfillSummary:
    """Summary of a generated or persisted backfill run."""

    run_tag: str
    start_time: datetime
    end_time: datetime
    days: int
    interval_seconds: int
    tick_count: int
    total_messages: int
    dirty_rate: float
    dirty_seed: int
    injected_counts: dict[str, int]


DWELL_SECONDS = 90
MIN_TRAVEL_SECONDS = 30
MAX_END_DELAY_SECONDS = 480
MAX_RECOVERY_RATIO = 0.2
MAX_STOP_MATCH_METERS = 30.0


@dataclass(frozen=True)
class _PrecomputedRoute:
    route_id: str
    points: tuple[tuple[float, float], ...]
    cumulative: tuple[float, ...]
    cycle_duration_seconds: int
    visits: tuple[tuple[str, int, int], ...]
    visit_vertices: tuple[int, ...]


@dataclass
class _TripTimeline:
    breakpoints: list[float]
    delays: list[int]
    boarded: set[int]


def _match_visits_to_vertices(
    points: tuple[tuple[float, float], ...],
    visits: tuple[tuple[str, int, int], ...],
    stops_by_id: dict[str, RouteStop],
) -> tuple[int, ...]:
    """Assign each ordered stop visit a strictly increasing geometry vertex.

    Dynamic programming minimizes the summed distance between each visited stop
    and its vertex, so repeated stops (terminals, return legs) map to the right
    pass of the corridor.
    """
    vertex_count = len(points)
    infinity = float("inf")
    costs: list[list[float]] = []
    for stop_id, _, _ in visits:
        stop = stops_by_id[stop_id]
        costs.append(
            [
                distance_meters((stop.latitude, stop.longitude), point)
                for point in points
            ]
        )

    best = [costs[0][:]]
    back: list[list[int]] = [[-1] * vertex_count]
    for k in range(1, len(visits)):
        row = [infinity] * vertex_count
        back_row = [-1] * vertex_count
        running_min = infinity
        running_arg = -1
        for j in range(vertex_count):
            if j > 0 and best[k - 1][j - 1] < running_min:
                running_min = best[k - 1][j - 1]
                running_arg = j - 1
            if running_arg >= 0:
                row[j] = running_min + costs[k][j]
                back_row[j] = running_arg
        best.append(row)
        back.append(back_row)

    vertex = min(range(vertex_count), key=lambda j: best[-1][j])
    path = [vertex]
    for k in range(len(visits) - 1, 0, -1):
        vertex = back[k][vertex]
        path.append(vertex)
    path.reverse()
    for k, vertex in enumerate(path):
        if costs[k][vertex] > MAX_STOP_MATCH_METERS:
            raise ValueError(
                f"Stop {visits[k][0]} is {costs[k][vertex]:.0f} m from the route geometry"
            )
    return tuple(path)


def _precompute_route(
    route: SignatureRoute, stops: tuple[RouteStop, ...]
) -> _PrecomputedRoute:
    points = tuple(route.geometry)
    cumulative = [0.0]
    for start, end in zip(points, points[1:]):
        cumulative.append(cumulative[-1] + distance_meters(start, end))
    if cumulative[-1] <= 0:
        raise ValueError(f"Route {route.route_id} must have non-zero geometry length")
    visits = tuple(
        (visit.stop_id, visit.sequence, visit.arrival_offset_seconds)
        for visit in route.visits
    )
    return _PrecomputedRoute(
        route_id=route.route_id,
        points=points,
        cumulative=tuple(cumulative),
        cycle_duration_seconds=route.cycle_duration_seconds,
        visits=visits,
        visit_vertices=_match_visits_to_vertices(
            points, visits, {stop.stop_id: stop for stop in stops}
        ),
    )


def _active_trip_start(
    timestamp: datetime, schedule: BusSchedule
) -> tuple[datetime, float] | None:
    local_time = timestamp.astimezone(MALANG_TIMEZONE)
    day = local_time.date()
    midnight = datetime.combine(day, datetime.min.time(), tzinfo=MALANG_TIMEZONE)
    first_dep = midnight + timedelta(seconds=schedule.first_departure_seconds)
    service_end = midnight + timedelta(seconds=schedule.service_end_seconds)

    if local_time < first_dep:
        prev_midnight = midnight - timedelta(days=1)
        prev_first = prev_midnight + timedelta(seconds=schedule.first_departure_seconds)
        prev_end = prev_midnight + timedelta(seconds=schedule.service_end_seconds)
        intervals = int((prev_end - prev_first).total_seconds() // schedule.repeat_interval_seconds)
        last_dep = prev_first + timedelta(seconds=intervals * schedule.repeat_interval_seconds)
        elapsed = (local_time - last_dep).total_seconds()
        if 0 <= elapsed < schedule.repeat_interval_seconds:
            return last_dep, elapsed
        return None

    if local_time <= service_end:
        elapsed_since_first = (local_time - first_dep).total_seconds()
        trip_index = int(elapsed_since_first // schedule.repeat_interval_seconds)
        trip_start = first_dep + timedelta(
            seconds=trip_index * schedule.repeat_interval_seconds
        )
        return trip_start, (local_time - trip_start).total_seconds()

    intervals = int((service_end - first_dep).total_seconds() // schedule.repeat_interval_seconds)
    last_dep = first_dep + timedelta(seconds=intervals * schedule.repeat_interval_seconds)
    elapsed = (local_time - last_dep).total_seconds()
    if 0 <= elapsed < schedule.repeat_interval_seconds:
        return last_dep, elapsed
    return None


def _trip_delays(
    traffic_seed: int,
    bus_id: str,
    route: _PrecomputedRoute,
    trip_start: datetime,
    repeat_interval_seconds: int,
) -> list[int]:
    """Deterministic per-visit delay (seconds) that builds up, then recovers."""
    rng = random.Random(f"{traffic_seed}:{bus_id}:{trip_start.isoformat()}")
    local_hour = trip_start.astimezone(MALANG_TIMEZONE).hour
    is_peak = (6 <= local_hour <= 9) or (15 <= local_hour <= 18)

    if route.route_id == "MLG-01":
        # Calmer corridor: mostly on time, occasional mild lateness at peak.
        if is_peak and rng.random() < 0.25:
            peak_delay = rng.randint(240, 420)
        else:
            peak_delay = rng.randint(0, 180)
    else:
        # Congested corridor: frequent lateness, occasional missed stops (> 10 min).
        roll = rng.random()
        if is_peak and roll < 0.25:
            peak_delay = rng.randint(650, 900)
        elif roll < 0.55:
            peak_delay = rng.randint(330, 560)
        else:
            peak_delay = rng.randint(60, 260)

    offsets = [offset for _, _, offset in route.visits]
    visit_count = len(offsets)
    delays = [0] * visit_count
    for k in range(1, visit_count):
        progress = offsets[k] / max(1, route.cycle_duration_seconds)
        ramp = min(1.0, progress / 0.5)
        delays[k] = max(0, int(peak_delay * ramp) + rng.randint(-30, 30))

    # The bus must be back at the terminal before its next scheduled departure.
    end_cap = max(
        0,
        min(
            MAX_END_DELAY_SECONDS,
            repeat_interval_seconds - route.cycle_duration_seconds - 2 * DWELL_SECONDS,
        ),
    )
    delays[-1] = min(delays[-1], end_cap)
    # Recovery is limited so the bus never has to exceed a plausible speed.
    for k in range(visit_count - 2, 0, -1):
        gap = offsets[k + 1] - offsets[k]
        delays[k] = min(delays[k], delays[k + 1] + int(MAX_RECOVERY_RATIO * gap))
    return delays


def _build_timeline(route: _PrecomputedRoute, delays: list[int]) -> _TripTimeline:
    """Breakpoints: even index = arrival at a stop, odd index = departure from it."""
    breakpoints: list[float] = []
    last_index = len(route.visits) - 1
    previous_departure = 0.0
    for k, (_, _, offset) in enumerate(route.visits):
        arrive = float(offset + delays[k])
        if k > 0:
            arrive = max(arrive, previous_departure + MIN_TRAVEL_SECONDS)
        breakpoints.append(arrive)
        if k < last_index:
            previous_departure = arrive + DWELL_SECONDS
            breakpoints.append(previous_departure)
    return _TripTimeline(breakpoints=breakpoints, delays=delays, boarded=set())


def _point_at_distance(
    route: _PrecomputedRoute, distance: float
) -> tuple[float, float, float]:
    cumulative = route.cumulative
    index = max(0, min(len(cumulative) - 2, bisect_right(cumulative, distance) - 1))
    start = route.points[index]
    end = route.points[index + 1]
    length = cumulative[index + 1] - cumulative[index]
    fraction = 0.0 if length <= 0 else (distance - cumulative[index]) / length
    fraction = max(0.0, min(1.0, fraction))
    latitude = start[0] + (end[0] - start[0]) * fraction
    longitude = start[1] + (end[1] - start[1]) * fraction
    if length <= 0:
        heading = 0.0
    else:
        heading = (
            math.degrees(
                math.atan2(
                    (end[1] - start[1]) * math.cos(math.radians(latitude)),
                    end[0] - start[0],
                )
            )
            % 360
        )
    return latitude, longitude, heading


def _timeline_state(
    route: _PrecomputedRoute, timeline: _TripTimeline, elapsed: float
) -> tuple[float, float, float, float, int | None]:
    """Return latitude, longitude, heading, speed_kmh, and dwelling visit index."""
    breakpoints = timeline.breakpoints
    index = max(0, bisect_right(breakpoints, elapsed) - 1)
    if index % 2 == 0:
        visit = index // 2
        latitude, longitude = route.points[route.visit_vertices[visit]]
        return latitude, longitude, 0.0, 0.0, visit

    visit = (index - 1) // 2
    start_distance = route.cumulative[route.visit_vertices[visit]]
    end_distance = route.cumulative[route.visit_vertices[visit + 1]]
    duration = breakpoints[index + 1] - breakpoints[index]
    fraction = (elapsed - breakpoints[index]) / duration
    distance = start_distance + (end_distance - start_distance) * fraction
    latitude, longitude, heading = _point_at_distance(route, distance)
    speed_kmh = (end_distance - start_distance) / duration * 3.6
    return latitude, longitude, heading, min(speed_kmh, 60.0), None


def generate_backfill_batches(
    catalog: SignatureCatalog,
    config: BackfillConfig,
    *,
    batch_size: int = 2000,
    counts_out: dict[str, int] | None = None,
) -> Iterator[list[dict[str, object]]]:
    """Yield deterministic batches of historical telemetry documents."""
    if len(catalog.schedules) != BUS_COUNT:
        raise ValueError(f"Expected schedules for {BUS_COUNT} buses")
    if batch_size < BUS_COUNT:
        raise ValueError("batch_size must be at least BUS_COUNT")

    end_time = config.resolved_end_time()
    start_time = end_time - timedelta(days=config.days)
    total_ticks = (config.days * 86_400) // config.interval_seconds

    precomputed_routes = {
        route_id: _precompute_route(route, catalog.stops_by_route[route_id])
        for route_id, route in catalog.routes.items()
    }
    sorted_schedules = sorted(catalog.schedules.values(), key=lambda item: item.bus_id)
    dirty_injector = (
        DirtyDataInjector(DirtyDataConfig(seed=config.dirty_seed, rate_per_type=config.dirty_rate))
        if config.dirty_rate > 0.0
        else None
    )

    occupancy_by_bus = {
        schedule.bus_id: (idx * 3) % 25
        for idx, schedule in enumerate(sorted_schedules, start=1)
    }
    trip_cache: dict[tuple[str, datetime], _TripTimeline] = {}
    pax_rng = random.Random(config.traffic_seed + 99)

    batch: list[dict[str, object]] = []
    seq_counter = 0

    for tick in range(total_ticks):
        timestamp = start_time + timedelta(seconds=tick * config.interval_seconds)
        tick_messages: list[dict[str, object]] = []

        for bus_number, schedule in enumerate(sorted_schedules, start=1):
            bus_id = schedule.bus_id
            route = precomputed_routes[schedule.route_id]
            active = _active_trip_start(timestamp, schedule)
            passengers_in = 0
            passengers_out = 0

            if active is None:
                latitude, longitude = route.points[0]
                heading = 0.0
                speed_kmh = 0.0
                occupancy = 0
                occupancy_by_bus[bus_id] = 0
            else:
                trip_start, elapsed_in_window = active
                cache_key = (bus_id, trip_start)
                timeline = trip_cache.get(cache_key)
                if timeline is None:
                    timeline = _build_timeline(
                        route,
                        _trip_delays(
                            config.traffic_seed,
                            bus_id,
                            route,
                            trip_start,
                            schedule.repeat_interval_seconds,
                        ),
                    )
                    trip_cache[cache_key] = timeline
                    if len(trip_cache) > BUS_COUNT * 4:
                        del trip_cache[next(iter(trip_cache))]

                latitude, longitude, heading, speed_kmh, dwell_visit = _timeline_state(
                    route, timeline, elapsed_in_window
                )
                last_visit = len(route.visits) - 1
                occupancy = occupancy_by_bus[bus_id]
                if dwell_visit is not None and dwell_visit not in timeline.boarded:
                    timeline.boarded.add(dwell_visit)
                    if dwell_visit == last_visit:
                        # Terminal: everyone alights.
                        passengers_out = occupancy
                        occupancy = 0
                    else:
                        passengers_out = pax_rng.randint(0, min(8, occupancy))
                        remaining = occupancy - passengers_out
                        room = PASSENGER_CAPACITY - remaining
                        passengers_in = (
                            pax_rng.randint(1, min(10, room)) if room > 0 else 0
                        )
                        occupancy = remaining + passengers_in
                    occupancy_by_bus[bus_id] = occupancy

            tick_messages.append(
                {
                    "message_id": (
                        f"{bus_id}-{int(timestamp.timestamp() * 1_000_000)}-{tick}"
                    ),
                    "device_id": f"GPS-{bus_number:03d}",
                    "device_type": "telematics",
                    "vehicle_id": bus_id,
                    "route_id": schedule.route_id,
                    "timestamp": timestamp.isoformat(),
                    "data": {
                        "lat": latitude,
                        "lon": longitude,
                        "speed_kmh": round(speed_kmh, 2),
                        "heading": round(heading, 2),
                        "passengers_in": passengers_in,
                        "passengers_out": passengers_out,
                        "occupancy": occupancy,
                    },
                }
            )

        if dirty_injector is not None:
            tick_messages, _ = dirty_injector.apply(tick_messages, tick)

        for index, message in enumerate(tick_messages):
            doc = dict(message)
            doc["_id"] = f"backfill:{config.run_tag}:{tick}:{index}"
            doc["source"] = "backfill"
            doc["backfill_run"] = config.run_tag
            doc["ingest_seq"] = seq_counter
            seq_counter += 1
            batch.append(doc)

        if len(batch) >= batch_size:
            yield batch
            batch = []

    if batch:
        yield batch

    if counts_out is not None:
        counts_out.clear()
        if dirty_injector is not None:
            counts_out.update(dirty_injector.injected_counts)
        else:
            counts_out.update({dirty_type: 0 for dirty_type in DIRTY_TYPES})


def run_backfill_generation(
    catalog: SignatureCatalog,
    config: BackfillConfig,
) -> BackfillSummary:
    """Run deterministic backfill generation in memory and return summary counts."""
    end_time = config.resolved_end_time()
    start_time = end_time - timedelta(days=config.days)
    total_ticks = (config.days * 86_400) // config.interval_seconds
    injected_counts: dict[str, int] = {}
    total_messages = 0
    for batch in generate_backfill_batches(
        catalog, config, batch_size=5000, counts_out=injected_counts
    ):
        total_messages += len(batch)

    return BackfillSummary(
        run_tag=config.run_tag,
        start_time=start_time,
        end_time=end_time,
        days=config.days,
        interval_seconds=config.interval_seconds,
        tick_count=total_ticks,
        total_messages=total_messages,
        dirty_rate=config.dirty_rate,
        dirty_seed=config.dirty_seed,
        injected_counts=injected_counts,
    )


def persist_backfill_to_mongo(
    catalog: SignatureCatalog,
    config: BackfillConfig,
    *,
    batch_size: int = 2000,
) -> BackfillSummary:
    """Persist deterministic backfill documents and run metadata idempotently to MongoDB."""
    from pymongo import MongoClient, ReplaceOne

    end_time = config.resolved_end_time()
    start_time = end_time - timedelta(days=config.days)
    total_ticks = (config.days * 86_400) // config.interval_seconds

    client = MongoClient(
        host=os.getenv("MONGO_HOST", "localhost"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.getenv("MONGO_INITDB_ROOT_USERNAME", "pid"),
        password=os.getenv("MONGO_INITDB_ROOT_PASSWORD", "change-me"),
        authSource="admin",
        serverSelectionTimeoutMS=10_000,
    )
    try:
        db = client[os.getenv("MONGO_DATABASE", "pid")]
        telemetry_col = db[os.getenv("MONGO_COLLECTION", "telemetry")]
        runs_col = db["backfill_runs"]
        telemetry_col.create_index("message_id")
        telemetry_col.create_index("vehicle_id")
        telemetry_col.create_index("ingest_seq")
        telemetry_col.create_index("backfill_run")

        injected_counts: dict[str, int] = {}
        total_messages = 0
        for batch in generate_backfill_batches(
            catalog, config, batch_size=batch_size, counts_out=injected_counts
        ):
            operations = [
                ReplaceOne({"_id": doc["_id"]}, doc, upsert=True)
                for doc in batch
            ]
            telemetry_col.bulk_write(operations, ordered=True)
            total_messages += len(batch)

        summary = BackfillSummary(
            run_tag=config.run_tag,
            start_time=start_time,
            end_time=end_time,
            days=config.days,
            interval_seconds=config.interval_seconds,
            tick_count=total_ticks,
            total_messages=total_messages,
            dirty_rate=config.dirty_rate,
            dirty_seed=config.dirty_seed,
            injected_counts=injected_counts,
        )
        runs_col.replace_one(
            {"_id": config.run_tag},
            {
                "_id": config.run_tag,
                "run_tag": summary.run_tag,
                "start_time": summary.start_time.isoformat(),
                "end_time": summary.end_time.isoformat(),
                "days": summary.days,
                "interval_seconds": summary.interval_seconds,
                "tick_count": summary.tick_count,
                "total_messages": summary.total_messages,
                "dirty_rate": summary.dirty_rate,
                "dirty_seed": summary.dirty_seed,
                "injected_counts": summary.injected_counts,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
            upsert=True,
        )
        return summary
    finally:
        client.close()


def main() -> None:
    end_time_raw = os.getenv("BACKFILL_END_TIME")
    end_time = (
        datetime.fromisoformat(end_time_raw.replace("Z", "+00:00"))
        if end_time_raw
        else None
    )
    config = BackfillConfig(
        days=int(os.getenv("BACKFILL_DAYS", str(DEFAULT_BACKFILL_DAYS))),
        interval_seconds=int(
            os.getenv("BACKFILL_INTERVAL_SECONDS", str(DEFAULT_INTERVAL_SECONDS))
        ),
        dirty_rate=float(os.getenv("DIRTY_RATE", str(DEFAULT_DIRTY_RATE))),
        dirty_seed=int(os.getenv("DIRTY_SEED", str(DEFAULT_DIRTY_SEED))),
        traffic_seed=int(os.getenv("TRAFFIC_SEED", str(DEFAULT_TRAFFIC_SEED))),
        end_time=end_time,
        run_tag=os.getenv("BACKFILL_RUN_TAG", "7d-backfill"),
    )
    catalog = load_signature_catalog()
    summary = persist_backfill_to_mongo(catalog, config)
    print(
        json.dumps(
            {
                "run_tag": summary.run_tag,
                "start_time": summary.start_time.isoformat(),
                "end_time": summary.end_time.isoformat(),
                "days": summary.days,
                "interval_seconds": summary.interval_seconds,
                "tick_count": summary.tick_count,
                "total_messages": summary.total_messages,
                "dirty_rate": summary.dirty_rate,
                "dirty_seed": summary.dirty_seed,
                "injected_counts": summary.injected_counts,
            },
            indent=2,
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
