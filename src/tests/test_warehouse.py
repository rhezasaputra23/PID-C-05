from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.warehouse import (
    MALANG_TIMEZONE,
    FactStopEventRecord,
    build_time_dimension_row,
    compute_route_performance,
    read_warehouse_schema,
)


class WarehouseSchemaAndMetricsTest(unittest.TestCase):
    def test_warehouse_schema_defines_star_schema_and_upsert_keys(self) -> None:
        schema = read_warehouse_schema()
        for table_name in (
            "dim_route",
            "dim_bus",
            "dim_stop",
            "dim_time",
            "fact_stop_event",
            "etl_batch_runs",
            "batch_data_quality_reports",
        ):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {table_name}", schema)
        self.assertIn("event_natural_key TEXT NOT NULL UNIQUE", schema)
        self.assertIn("REFERENCES dim_bus", schema)
        self.assertIn("REFERENCES dim_route", schema)
        self.assertIn("REFERENCES dim_stop", schema)
        self.assertIn("REFERENCES dim_time", schema)

    def test_dim_time_key_is_deterministic_wib_hour(self) -> None:
        utc_time = datetime(2026, 12, 6, 1, 30, tzinfo=timezone.utc)  # 08:30 WIB (peak)
        row = build_time_dimension_row(utc_time)
        self.assertEqual(row["time_key"], 2026120608)
        self.assertEqual(row["hour"], 8)
        self.assertTrue(row["is_peak_hour"])
        self.assertEqual(row["full_date"], datetime(2026, 12, 6, 8, 30, tzinfo=MALANG_TIMEZONE).date())

    def test_route_performance_includes_missed_stops_in_on_time_rate_and_ranks_best_worst(
        self,
    ) -> None:
        base = datetime(2026, 12, 6, 7, 0, tzinfo=MALANG_TIMEZONE)
        facts = [
            # MLG-01: 3 scheduled: 2 on_time, 1 late -> on_time_rate = 66.67%
            FactStopEventRecord(
                bus_id="BUS-001",
                route_id="MLG-01",
                route_name="Koridor I",
                stop_id="TJ1-GOR",
                scheduled_time=base,
                observed_time=base + timedelta(seconds=60),
                departure_time=base + timedelta(seconds=120),
                status="on_time",
                delay_seconds=60,
                passengers_in=4,
                passengers_out=1,
                occupancy=10,
            ),
            FactStopEventRecord(
                bus_id="BUS-001",
                route_id="MLG-01",
                route_name="Koridor I",
                stop_id="TJ1-MAD",
                scheduled_time=base + timedelta(minutes=20),
                observed_time=base + timedelta(minutes=20, seconds=180),
                departure_time=None,
                status="on_time",
                delay_seconds=180,
                passengers_in=2,
                passengers_out=3,
                occupancy=9,
            ),
            FactStopEventRecord(
                bus_id="BUS-001",
                route_id="MLG-01",
                route_name="Koridor I",
                stop_id="TJ1-STA",
                scheduled_time=base + timedelta(minutes=40),
                observed_time=base + timedelta(minutes=47),
                departure_time=None,
                status="late",
                delay_seconds=420,
                passengers_in=1,
                passengers_out=2,
                occupancy=8,
            ),
            # MLG-02: 3 scheduled: 1 on_time, 1 late, 1 missed -> on_time_rate = 33.33%
            FactStopEventRecord(
                bus_id="BUS-011",
                route_id="MLG-02",
                route_name="Koridor II",
                stop_id="TJ2-KAN",
                scheduled_time=base,
                observed_time=base + timedelta(seconds=120),
                departure_time=None,
                status="on_time",
                delay_seconds=120,
                passengers_in=5,
                passengers_out=0,
                occupancy=12,
            ),
            FactStopEventRecord(
                bus_id="BUS-011",
                route_id="MLG-02",
                route_name="Koridor II",
                stop_id="TJ2-GON",
                scheduled_time=base + timedelta(minutes=20),
                observed_time=base + timedelta(minutes=28),
                departure_time=None,
                status="late",
                delay_seconds=480,
                passengers_in=2,
                passengers_out=1,
                occupancy=13,
            ),
            FactStopEventRecord(
                bus_id="BUS-011",
                route_id="MLG-02",
                route_name="Koridor II",
                stop_id="TJ2-BUL",
                scheduled_time=base + timedelta(minutes=45),
                observed_time=None,
                departure_time=None,
                status="missed",
                delay_seconds=660,
                passengers_in=0,
                passengers_out=0,
                occupancy=13,
            ),
        ]

        report = compute_route_performance(facts)
        self.assertEqual(report["best_route"]["route_id"], "MLG-01")
        self.assertEqual(report["worst_route"]["route_id"], "MLG-02")

        by_route = {row["route_id"]: row for row in report["routes"]}
        mlg01 = by_route["MLG-01"]
        self.assertEqual(mlg01["scheduled_stops"], 3)
        self.assertEqual(mlg01["observed_stops"], 3)
        self.assertEqual(mlg01["missed_stops"], 0)
        self.assertEqual(mlg01["on_time_stops"], 2)
        self.assertAlmostEqual(mlg01["on_time_rate_pct"], 66.67, places=2)
        self.assertAlmostEqual(mlg01["avg_delay_seconds"], 220.0, places=1)

        mlg02 = by_route["MLG-02"]
        self.assertEqual(mlg02["scheduled_stops"], 3)
        self.assertEqual(mlg02["observed_stops"], 2)
        self.assertEqual(mlg02["missed_stops"], 1)
        self.assertEqual(mlg02["on_time_stops"], 1)
        # On-time rate includes missed stops in denominator: 1 / 3 = 33.33%
        self.assertAlmostEqual(mlg02["on_time_rate_pct"], 33.33, places=2)
        self.assertAlmostEqual(mlg02["avg_delay_seconds"], 300.0, places=1)


if __name__ == "__main__":
    unittest.main()

