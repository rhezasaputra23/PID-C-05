"""Deterministic 7-day historical telemetry backfill generator."""

from __future__ import annotations

import json
import math
import os
import random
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


@dataclass(frozen=True)
class _PrecomputedRoute:
    route_id: str
    segments: tuple[tuple[tuple[float, float], tuple[float, float], float, float], ...]
    total_distance: float
    cycle_duration_seconds: int
    stops_by_id: dict[str, RouteStop]
    visits: tuple[tuple[str, int, int], ...]


def _precompute_route(
    route: SignatureRoute, stops: tuple[RouteStop, ...]
) -> _PrecomputedRoute:
    raw_segments = []
    cumulative = 0.0
    for start, end in zip(route.points if hasattr(route, "points") else route.geometry, (route.points if hasattr(route, "points") else route.geometry)[1:]):
        dist = distance_meters(start, end)
        if dist > 0:
            raw_segments.append((start, end, dist, cumulative))
            cumulative += dist
    if cumulative <= 0:
        raise ValueError(f"Route {route.route_id} must have non-zero geometry length")
    return _PrecomputedRoute(
        route_id=route.route_id,
        segments=tuple(raw_segments),
        total_distance=cumulative,
        cycle_duration_seconds=route.cycle_duration_seconds,
        stops_by_id={stop.stop_id: stop for stop in stops},
        visits=tuple(
            (visit.stop_id, visit.sequence, visit.arrival_offset_seconds)
            for visit in route.visits
        ),
    )


def _fast_position_on_corridor(
    route: _PrecomputedRoute, elapsed_seconds: float
) -> tuple[float, float, float, float]:
    clamped = max(0.0, min(float(route.cycle_duration_seconds), elapsed_seconds))
    target_distance = (
        (clamped % route.cycle_duration_seconds)
        * route.total_distance
        / route.cycle_duration_seconds
    )
    if clamped >= route.cycle_duration_seconds:
        start, end, _, _ = route.segments[-1]
        fraction = 1.0
    else:
        start, end, seg_dist, dist_before = route.segments[-1]
        fraction = 1.0
        for s_pt, e_pt, s_len, d_before in route.segments:
            if target_distance <= d_before + s_len:
                start, end, seg_dist, dist_before = s_pt, e_pt, s_len, d_before
                fraction = (target_distance - dist_before) / seg_dist
                break

    latitude = start[0] + (end[0] - start[0]) * fraction
    longitude = start[1] + (end[1] - start[1]) * fraction
    heading = (
        math.degrees(
            math.atan2(
                (end[1] - start[1]) * math.cos(math.radians(latitude)),
                end[0] - start[0],
            )
        )
        % 360
    )
    speed_kmh = min(55.0, max(8.0, route.total_distance * 3.6 / route.cycle_duration_seconds))
    return latitude, longitude, heading, speed_kmh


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


def _trip_delay_profile(
    traffic_seed: int,
    bus_id: str,
    route: _PrecomputedRoute,
    trip_start: datetime,
    repeat_interval_seconds: int,
) -> tuple[int, dict[int, int]]:
    """Return deterministic (trip_base_delay_s, per_sequence_delay_s) for a trip."""
    rng = random.Random(f"{traffic_seed}:{bus_id}:{trip_start.isoformat()}")
    local_hour = trip_start.astimezone(MALANG_TIMEZONE).hour
    is_peak = (6 <= local_hour <= 9) or (15 <= local_hour <= 18)

    if route.route_id == "MLG-01":
        # Stronger corridor: mostly on time (<= 5 min), occasional mild late arrival.
        if is_peak and rng.random() < 0.25:
            base_delay = rng.randint(240, 420)
        else:
            base_delay = rng.randint(0, 180)
    else:
        # Congested corridor: more frequent late arrivals (> 5 min) and occasional missed stops (> 10 min).
        roll = rng.random()
        if is_peak and roll < 0.25:
            base_delay = rng.randint(630, 780)
        elif roll < 0.55:
            base_delay = rng.randint(330, 560)
        else:
            base_delay = rng.randint(60, 260)

    max_slack = max(60, repeat_interval_seconds - route.cycle_duration_seconds - 60)
    # Per-stop cumulative delay tapers near end of cycle if needed so trips don't collide.
    stop_delays: dict[int, int] = {}
    for _, seq, offset in route.visits:
        if seq <= 1:
            stop_delays[seq] = 0
            continue
        progress = offset / max(1, route.cycle_duration_seconds)
        jitter = rng.randint(-30, 60)
        raw_delay = max(0, base_delay + jitter)
        if progress > 0.85:
            raw_delay = min(raw_delay, max_slack)
        stop_delays[seq] = raw_delay
    return base_delay, stop_delays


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
    trip_cache: dict[tuple[str, datetime], tuple[int, dict[int, int], dict[int, int]]] = {}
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
                latitude, longitude = route.segments[0][0]
                heading = 0.0
                speed_kmh = 0.0
                occupancy = 0
                occupancy_by_bus[bus_id] = 0
            else:
                trip_start, elapsed_in_window = active
                cache_key = (bus_id, trip_start)
                if cache_key not in trip_cache:
                    base_delay, stop_delays = _trip_delay_profile(
                        config.traffic_seed,
                        bus_id,
                        route,
                        trip_start,
                        schedule.repeat_interval_seconds,
                    )
                    # Map tick offset (seconds since trip_start) -> visit sequence
                    # for non-missed stops so 1-minute samples hit the 50m geofence.
                    stop_tick_map: dict[int, int] = {}
                    for _, seq, offset in route.visits:
                        delay_s = stop_delays[seq]
                        if seq > 1 and delay_s > 600:
                            # Missed stop: bus is delayed >10m and does not enter stop geofence on schedule.
                            continue
                        actual_offset = offset + delay_s
                        snapped_offset = int(
                            round(actual_offset / config.interval_seconds)
                            * config.interval_seconds
                        )
                        if 0 <= snapped_offset < schedule.repeat_interval_seconds:
                            stop_tick_map.setdefault(snapped_offset, seq)
                    trip_cache[cache_key] = (base_delay, stop_delays, stop_tick_map)
                    if len(trip_cache) > BUS_COUNT * 4:
                        oldest_key = next(iter(trip_cache))
                        del trip_cache[oldest_key]

                base_delay, stop_delays, stop_tick_map = trip_cache[cache_key]
                snapped_elapsed = int(round(elapsed_in_window))

                if snapped_elapsed in stop_tick_map:
                    seq = stop_tick_map[snapped_elapsed]
                    stop_id = route.visits[seq - 1][0]
                    stop = route.stops_by_id[stop_id]
                    latitude = stop.latitude
                    longitude = stop.longitude
                    heading = 0.0
                    speed_kmh = 0.0
                    current_occ = occupancy_by_bus[bus_id]
                    passengers_out = pax_rng.randint(0, min(8, current_occ))
                    max_board = PASSENGER_CAPACITY - (current_occ - passengers_out)
                    passengers_in = pax_rng.randint(1, min(10, max(1, max_board))) if max_board > 0 else 0
                    occupancy = max(0, min(PASSENGER_CAPACITY, current_occ - passengers_out + passengers_in))
                    occupancy_by_bus[bus_id] = occupancy
                elif elapsed_in_window >= route.cycle_duration_seconds + min(
                    base_delay,
                    max(0, schedule.repeat_interval_seconds - route.cycle_duration_seconds - 60),
                ):
                    latitude, longitude = route.segments[0][0]
                    heading = 0.0
                    speed_kmh = 0.0
                    occupancy = 0
                    occupancy_by_bus[bus_id] = 0
                else:
                    # Scale elapsed time smoothly across the effective delayed cycle.
                    effective_cycle = min(
                        schedule.repeat_interval_seconds - 60,
                        route.cycle_duration_seconds + max(0, base_delay // 2),
                    )
                    corridor_elapsed = (
                        elapsed_in_window
                        * route.cycle_duration_seconds
                        / max(1, effective_cycle)
                    )
                    latitude, longitude, heading, speed_kmh = _fast_position_on_corridor(
                        route, corridor_elapsed
                    )
                    occupancy = occupancy_by_bus[bus_id]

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
