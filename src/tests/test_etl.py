from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.backfill import BackfillConfig, generate_backfill_batches
from bus_pipeline.data_quality import DIRTY_TYPES
from bus_pipeline.etl import run_pandas_etl_transform
from bus_pipeline.signature import (
    MALANG_TIMEZONE,
    BusSchedule,
    RouteStop,
    ScheduledVisit,
    SignatureCatalog,
    SignatureRoute,
)
from bus_pipeline.warehouse import compute_route_performance


def _sample_catalog() -> tuple[SignatureCatalog, dict[str, str]]:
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
    catalog = SignatureCatalog(
        routes={"MLG-01": mlg01_route, "MLG-02": mlg02_route},
        stops_by_route={"MLG-01": mlg01_stops, "MLG-02": mlg02_stops},
        schedules=schedules,
    )
    route_names = {
        "MLG-01": "Trans Jatim Koridor I",
        "MLG-02": "Trans Jatim Koridor II",
    }
    return catalog, route_names


class PandasEtlTest(unittest.TestCase):
    def test_etl_detects_all_dirty_types_and_builds_facts(self) -> None:
        base = datetime(2026, 12, 6, 7, 20, tzinfo=MALANG_TIMEZONE)
        catalog, route_names = _sample_catalog()
        raw_docs = [
            # 1. Valid departure near S1-A
            {
                "_id": "d1",
                "message_id": "m1",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": base.isoformat(),
                "ingest_seq": 1,
                "data": {
                    "lat": -7.9000,
                    "lon": 112.6000,
                    "speed_kmh": 0.0,
                    "heading": 0.0,
                    "passengers_in": 4,
                    "passengers_out": 0,
                    "occupancy": 4,
                },
            },
            # 2. Duplicate of m1
            {
                "_id": "d2",
                "message_id": "m1",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": base.isoformat(),
                "ingest_seq": 2,
                "data": {
                    "lat": -7.9000,
                    "lon": 112.6000,
                    "speed_kmh": 0.0,
                    "heading": 0.0,
                    "passengers_in": 4,
                    "passengers_out": 0,
                    "occupancy": 4,
                },
            },
            # 3. Missing coordinates
            {
                "_id": "d3",
                "message_id": "m2",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": (base + timedelta(minutes=1)).isoformat(),
                "ingest_seq": 3,
                "data": {
                    "lat": None,
                    "lon": None,
                    "speed_kmh": 15.0,
                    "heading": 45.0,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": 4,
                },
            },
            # 4. GPS jump (+0.05 deg lat in 60s -> ~333 km/h > 60 km/h)
            {
                "_id": "d4",
                "message_id": "m3",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": (base + timedelta(minutes=2)).isoformat(),
                "ingest_seq": 4,
                "data": {
                    "lat": -7.8500,
                    "lon": 112.6000,
                    "speed_kmh": 20.0,
                    "heading": 45.0,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": 4,
                },
            },
            # 5. Valid on-corridor reading at 07:05
            {
                "_id": "d5",
                "message_id": "m4",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": (base + timedelta(minutes=5)).isoformat(),
                "ingest_seq": 5,
                "data": {
                    "lat": -7.9020,
                    "lon": 112.6020,
                    "speed_kmh": 25.0,
                    "heading": 45.0,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": 4,
                },
            },
            # 6. Late / out-of-order (07:02 arriving after 07:05)
            {
                "_id": "d6",
                "message_id": "m5-late",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": (base + timedelta(minutes=2)).isoformat(),
                "ingest_seq": 6,
                "data": {
                    "lat": -7.9010,
                    "lon": 112.6010,
                    "speed_kmh": 20.0,
                    "heading": 45.0,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": 4,
                },
            },
            # 7. Valid arrival at S1-B (scheduled 07:20 -> arrives 07:22 = 120s delay, on_time)
            {
                "_id": "d7",
                "message_id": "m6",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": (base + timedelta(minutes=22)).isoformat(),
                "ingest_seq": 7,
                "data": {
                    "lat": -7.9050,
                    "lon": 112.6050,
                    "speed_kmh": 0.0,
                    "heading": 0.0,
                    "passengers_in": 6,
                    "passengers_out": 2,
                    "occupancy": 8,
                },
            },
            # 8. Valid reading at 07:51 (>10m after S1-C scheduled 07:40) -> marks S1-C missed
            {
                "_id": "d8",
                "message_id": "m7",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": (base + timedelta(minutes=51)).isoformat(),
                "ingest_seq": 8,
                "data": {
                    "lat": -7.9050,
                    "lon": 112.6050,
                    "speed_kmh": 20.0,
                    "heading": 225.0,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": 8,
                },
            },
        ]

        result = run_pandas_etl_transform(raw_docs, catalog, route_names)
        self.assertEqual(result.raw_record_count, 8)
        self.assertEqual(result.valid_record_count, 4)
        for dirty_type in DIRTY_TYPES:
            self.assertEqual(result.detected_counts[dirty_type], 1)
            self.assertEqual(result.handled_counts[dirty_type], 1)

        by_stop = {fact.stop_id: fact for fact in result.facts}
        self.assertIn("S1-B", by_stop)
        self.assertEqual(by_stop["S1-B"].status, "on_time")
        self.assertEqual(by_stop["S1-B"].delay_seconds, 120)
        self.assertEqual(by_stop["S1-B"].passengers_in, 6)
        self.assertEqual(by_stop["S1-B"].passengers_out, 2)

        self.assertIn("S1-C", by_stop)
        self.assertEqual(by_stop["S1-C"].status, "missed")
        self.assertFalse(by_stop["S1-C"].is_observed)
        self.assertTrue(by_stop["S1-C"].is_missed)

    def test_backfill_to_etl_to_route_performance_roundtrip(self) -> None:
        catalog, route_names = _sample_catalog()
        injected: dict[str, int] = {}
        config = BackfillConfig(
            days=1,
            interval_seconds=60,
            dirty_rate=0.01,
            dirty_seed=42,
            end_time=datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc),
        )
        raw_docs = [
            doc
            for batch in generate_backfill_batches(
                catalog, config, batch_size=5000, counts_out=injected
            )
            for doc in batch
        ]
        result = run_pandas_etl_transform(
            raw_docs, catalog, route_names, injected_counts=injected
        )
        self.assertGreater(len(result.facts), 0)
        for dirty_type in DIRTY_TYPES:
            self.assertEqual(
                result.detected_counts[dirty_type],
                result.handled_counts[dirty_type],
            )
            # Detection should be close to injected counts.
            self.assertGreater(result.detected_counts[dirty_type], 0)

        perf = compute_route_performance(result.facts)
        self.assertEqual(len(perf["routes"]), 2)
        self.assertIsNotNone(perf["best_route"])
        self.assertIsNotNone(perf["worst_route"])

    def test_backfill_documents_sort_before_live_documents_without_ingest_seq(self) -> None:
        catalog, route_names = _sample_catalog()
        backfill_time = datetime(2026, 12, 5, 7, 20, tzinfo=MALANG_TIMEZONE)
        live_time = datetime(2026, 12, 6, 8, 0, tzinfo=MALANG_TIMEZONE)
        # Live doc appears first in MongoDB cursor without ingest_seq.
        raw_docs = [
            {
                "_id": "live-1",
                "message_id": "live-m1",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": live_time.isoformat(),
                "data": {
                    "lat": -7.9020,
                    "lon": 112.6020,
                    "speed_kmh": 20.0,
                    "heading": 45.0,
                    "passengers_in": 0,
                    "passengers_out": 0,
                    "occupancy": 2,
                },
            },
            {
                "_id": "bf-1",
                "message_id": "bf-m1",
                "vehicle_id": "BUS-001",
                "route_id": "MLG-01",
                "timestamp": backfill_time.isoformat(),
                "source": "backfill",
                "ingest_seq": 0,
                "data": {
                    "lat": -7.9000,
                    "lon": 112.6000,
                    "speed_kmh": 0.0,
                    "heading": 0.0,
                    "passengers_in": 3,
                    "passengers_out": 0,
                    "occupancy": 3,
                },
            },
        ]
        result = run_pandas_etl_transform(raw_docs, catalog, route_names)
        self.assertEqual(result.valid_record_count, 2)
        self.assertEqual(result.detected_counts["late_out_of_order"], 0)


if __name__ == "__main__":
    unittest.main()
