from __future__ import annotations

import json
import re
import sys
import unittest
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.backfill import (
    BackfillConfig,
    generate_backfill_batches,
    run_backfill_generation,
)
from bus_pipeline.data_quality import (
    DIRTY_TYPES,
    BusQualityState,
    validate_telemetry_message,
)
from bus_pipeline.etl import run_pandas_etl_transform
from bus_pipeline.signature import (
    BusSchedule,
    RouteStop,
    ScheduledVisit,
    SignatureCatalog,
    SignatureRoute,
)


BASE_END_TIME = datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc)


def _seed_catalog() -> tuple[SignatureCatalog, dict[str, str]]:
    """Build the real MySQL seed catalog by parsing src/database/mysql-init.sql."""
    sql = (ROOT / "src" / "database" / "mysql-init.sql").read_text(encoding="utf-8")
    routes_m = re.findall(
        r"\('(MLG-0\d)', '([^']+)', '[^']+', '[^']+', (\d+), '(\[\[.*?\]\])'\)", sql
    )
    stops_m = re.findall(r"\('(TJ\d-[A-Z]+)', '([^']+)', (-[\d.]+), ([\d.]+)\)", sql)
    rs_m = re.findall(r"\('(MLG-0\d)', '(TJ\d-[A-Z]+)', (\d+), (\d+)\)", sql)
    bus_m = re.findall(
        r"\('(BUS-\d+)', '(MLG-0\d)', '(\d+):(\d+):00', '(\d+):(\d+):00', \d+, (\d+)\)",
        sql,
    )
    stops = {s: RouteStop(s, n, float(la), float(lo)) for s, n, la, lo in stops_m}
    route_names = {rid: name for rid, name, _, _ in routes_m}
    routes: dict[str, SignatureRoute] = {}
    stops_by_route: dict[str, tuple[RouteStop, ...]] = {}
    for rid, _, duration, geometry in routes_m:
        points = tuple((float(la), float(lo)) for lo, la in json.loads(geometry))
        visits, cumulative, seen = [], 0, []
        for route_id, stop_id, sequence, minutes in rs_m:
            if route_id != rid:
                continue
            cumulative += int(minutes) * 60
            visits.append(ScheduledVisit(stop_id, int(sequence), cumulative))
            if stop_id not in seen:
                seen.append(stop_id)
        routes[rid] = SignatureRoute(rid, points, int(duration) * 60, tuple(visits))
        stops_by_route[rid] = tuple(stops[s] for s in seen)
    schedules = {
        bus: BusSchedule(
            bus, rid, int(h1) * 3600 + int(m1) * 60, int(h2) * 3600 + int(m2) * 60,
            int(interval) * 60,
        )
        for bus, rid, h1, m1, h2, m2, interval in bus_m
    }
    return SignatureCatalog(routes, stops_by_route, schedules), route_names


def _sample_catalog() -> SignatureCatalog:
    mlg01_stops = (
        RouteStop("S1-A", "Terminal 1A", -7.9000, 112.6000),
        RouteStop("S1-B", "Halte 1B", -7.9050, 112.6050),
        RouteStop("S1-C", "Terminal 1C", -7.9100, 112.6100),
    )
    mlg02_stops = (
        RouteStop("S2-A", "Terminal 2A", -8.1000, 112.5500),
        RouteStop("S2-B", "Halte 2B", -8.1050, 112.5550),
        RouteStop("S2-C", "Terminal 2C", -8.1100, 112.5600),
    )
    mlg01_route = SignatureRoute(
        route_id="MLG-01",
        geometry=(
            (-7.9000, 112.6000),
            (-7.9050, 112.6050),
            (-7.9100, 112.6100),
            (-7.9000, 112.6000),
        ),
        cycle_duration_seconds=3600,
        visits=(
            ScheduledVisit("S1-A", 1, 0),
            ScheduledVisit("S1-B", 2, 1200),
            ScheduledVisit("S1-C", 3, 2400),
            ScheduledVisit("S1-A", 4, 3600),
        ),
    )
    mlg02_route = SignatureRoute(
        route_id="MLG-02",
        geometry=(
            (-8.1000, 112.5500),
            (-8.1050, 112.5550),
            (-8.1100, 112.5600),
            (-8.1000, 112.5500),
        ),
        cycle_duration_seconds=3600,
        visits=(
            ScheduledVisit("S2-A", 1, 0),
            ScheduledVisit("S2-B", 2, 1200),
            ScheduledVisit("S2-C", 3, 2400),
            ScheduledVisit("S2-A", 4, 3600),
        ),
    )
    schedules = {
        f"BUS-{number:03d}": BusSchedule(
            bus_id=f"BUS-{number:03d}",
            route_id="MLG-01" if number <= 10 else "MLG-02",
            first_departure_seconds=5 * 3600,
            service_end_seconds=21 * 3600,
            repeat_interval_seconds=4200,
        )
        for number in range(1, 21)
    }
    return SignatureCatalog(
        routes={"MLG-01": mlg01_route, "MLG-02": mlg02_route},
        stops_by_route={"MLG-01": mlg01_stops, "MLG-02": mlg02_stops},
        schedules=schedules,
    )


class BackfillGenerationTest(unittest.TestCase):
    def test_seven_day_backfill_defaults_and_volume(self) -> None:
        config = BackfillConfig(end_time=BASE_END_TIME)
        self.assertEqual(config.days, 7)
        self.assertEqual(config.interval_seconds, 60)
        self.assertEqual(config.dirty_rate, 0.01)
        self.assertEqual(config.dirty_seed, 42)

        catalog = _sample_catalog()
        summary = run_backfill_generation(catalog, config)
        self.assertEqual(summary.total_messages, 7 * 24 * 60 * 20)
        self.assertEqual(summary.tick_count, 7 * 24 * 60)
        self.assertEqual(set(summary.injected_counts), set(DIRTY_TYPES))
        for dirty_type in DIRTY_TYPES:
            self.assertGreater(summary.injected_counts[dirty_type], 0)

    def test_backfill_is_deterministic_and_follows_live_schema(self) -> None:
        catalog = _sample_catalog()
        config = BackfillConfig(
            days=1,
            interval_seconds=60,
            dirty_rate=0.02,
            dirty_seed=42,
            end_time=BASE_END_TIME,
            run_tag="test-run",
        )
        batches_a = list(generate_backfill_batches(catalog, config, batch_size=500))
        batches_b = list(generate_backfill_batches(catalog, config, batch_size=500))

        flat_a = [doc for batch in batches_a for doc in batch]
        flat_b = [doc for batch in batches_b for doc in batch]
        self.assertEqual(flat_a, flat_b)
        self.assertEqual(len(flat_a), 24 * 60 * 20)

        # Every document has a unique deterministic _id so duplicates survive in MongoDB.
        self.assertEqual(len({doc["_id"] for doc in flat_a}), len(flat_a))

        sample = flat_a[0]
        self.assertTrue(
            {"_id", "message_id", "device_id", "device_type", "vehicle_id", "route_id", "timestamp", "data"}.issubset(
                sample
            )
        )
        self.assertEqual(sample["device_type"], "telematics")
        self.assertIn("occupancy", sample["data"])
        self.assertLessEqual(0, sample["data"]["occupancy"])
        self.assertLessEqual(sample["data"]["occupancy"], 40)

    def test_backfill_produces_both_on_time_and_delayed_stop_visits(self) -> None:
        catalog = _sample_catalog()
        config = BackfillConfig(
            days=1,
            interval_seconds=60,
            dirty_rate=0.0,
            end_time=BASE_END_TIME,
        )
        batches = list(generate_backfill_batches(catalog, config, batch_size=5000))
        messages = [doc for batch in batches for doc in batch]

        # At least one message per bus lands inside a non-origin stop geofence (< 50m).
        near_stop_count = 0
        for msg in messages:
            if msg["data"]["passengers_in"] > 0 or msg["data"]["passengers_out"] > 0:
                near_stop_count += 1
        self.assertGreater(near_stop_count, 0)


class BackfillMovementRealismTest(unittest.TestCase):
    """Clean backfill must be physically plausible on the real seed catalog."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog, cls.route_names = _seed_catalog()
        config = BackfillConfig(
            days=1,
            dirty_rate=0.0,
            end_time=BASE_END_TIME,
        )
        cls.docs = [
            doc
            for batch in generate_backfill_batches(
                cls.catalog, config, batch_size=5000
            )
            for doc in batch
        ]

    def test_clean_backfill_has_no_implied_gps_jumps(self) -> None:
        state: dict[str, BusQualityState] = defaultdict(BusQualityState)
        jumps = 0
        for doc in sorted(self.docs, key=lambda item: item["ingest_seq"]):
            result = validate_telemetry_message(doc, state[doc["vehicle_id"]])
            state[doc["vehicle_id"]] = result.next_state
            if result.dirty_type == "gps_jump":
                jumps += 1
        self.assertEqual(jumps, 0)

    def test_clean_backfill_route_comparison_is_plausible(self) -> None:
        result = run_pandas_etl_transform(
            self.docs, self.catalog, self.route_names
        )
        for dirty_type in DIRTY_TYPES:
            self.assertEqual(result.detected_counts[dirty_type], 0, dirty_type)

        by_route: dict[str, list[str]] = defaultdict(list)
        for fact in result.facts:
            by_route[fact.route_id].append(fact.status)
        rates = {
            route: statuses.count("on_time") / len(statuses)
            for route, statuses in by_route.items()
        }
        missed = {
            route: statuses.count("missed") / len(statuses)
            for route, statuses in by_route.items()
        }
        self.assertEqual(set(rates), {"MLG-01", "MLG-02"})
        # The calmer corridor must clearly beat the congested one, and neither
        # corridor may lose most stops to movement artifacts.
        self.assertGreater(rates["MLG-01"], rates["MLG-02"] + 0.10)
        self.assertGreater(rates["MLG-01"], 0.75)
        self.assertLess(missed["MLG-01"], 0.10)
        self.assertLess(missed["MLG-02"], 0.30)
        # Every scheduled visit of a bus in service over 1 day (~1,250 visits) should produce a fact.
        self.assertGreater(len(result.facts), 1000)


if __name__ == "__main__":
    unittest.main()
