from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.kpi import TelemetrySample, compute_window_kpi
from bus_pipeline.signature import (
    BusSchedule,
    RouteStop,
    ScheduledVisit,
    SignatureCatalog,
    SignatureRoute,
    detect_missed_stops,
)


MALANG_TZ = timezone(timedelta(hours=7))


def _test_catalog() -> SignatureCatalog:
    stops = (
        RouteStop("S1", "Terminal Awal", -7.9, 112.6),
        RouteStop("S2", "Halte Tengah", -7.905, 112.6),
        RouteStop("S3", "Terminal Akhir", -7.91, 112.6),
    )
    route = SignatureRoute(
        route_id="MLG-01",
        geometry=((-7.9, 112.6), (-7.905, 112.6), (-7.91, 112.6), (-7.9, 112.6)),
        cycle_duration_seconds=1200,
        visits=(
            ScheduledVisit("S1", 1, 0),
            ScheduledVisit("S2", 2, 300),
            ScheduledVisit("S3", 3, 600),
            ScheduledVisit("S1", 4, 1200),
        ),
    )
    schedule = BusSchedule(
        bus_id="BUS-001",
        route_id="MLG-01",
        first_departure_seconds=7 * 3600,
        service_end_seconds=21 * 3600,
        repeat_interval_seconds=1800,
    )
    return SignatureCatalog(
        routes={"MLG-01": route},
        stops_by_route={"MLG-01": stops},
        schedules={"BUS-001": schedule},
    )


class MissedStopDetectionTest(unittest.TestCase):
    def test_stop_not_missed_at_or_before_ten_minutes(self) -> None:
        catalog = _test_catalog()
        # Trip starts 07:00 WIB; S2 scheduled at 07:05 WIB.
        # At 07:15 WIB (exactly 10 minutes late), not missed yet.
        at_ten_minutes = datetime(2026, 12, 6, 7, 15, 0, tzinfo=MALANG_TZ)
        events, alerts = detect_missed_stops(
            message_id="m-10",
            bus_id="BUS-001",
            route_id="MLG-01",
            event_time=at_ten_minutes,
            catalog=catalog,
            recorded_stop_keys=set(),
        )
        self.assertEqual(events, ())
        self.assertEqual(alerts, ())

    def test_stop_marked_missed_after_ten_minutes_and_not_duplicated(self) -> None:
        catalog = _test_catalog()
        # S2 scheduled at 07:05 WIB; at 07:15:01 WIB (10m 1s late), S2 is missed.
        after_ten_minutes = datetime(2026, 12, 6, 7, 15, 1, tzinfo=MALANG_TZ)
        events, alerts = detect_missed_stops(
            message_id="m-11",
            bus_id="BUS-001",
            route_id="MLG-01",
            event_time=after_ten_minutes,
            catalog=catalog,
            recorded_stop_keys=set(),
        )
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].stop_id, "S2")
        self.assertEqual(events[0].event_type, "missed")
        self.assertEqual(events[0].delay_seconds, 601)

        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].alert_type, "missed_stop")
        self.assertEqual(alerts[0].stop_id, "S2")

        # If S2 was already recorded (arrived or already marked missed), no duplicate.
        scheduled_s2 = datetime(2026, 12, 6, 7, 5, 0, tzinfo=MALANG_TZ)
        events_again, alerts_again = detect_missed_stops(
            message_id="m-12",
            bus_id="BUS-001",
            route_id="MLG-01",
            event_time=after_ten_minutes + timedelta(seconds=10),
            catalog=catalog,
            recorded_stop_keys={("S2", scheduled_s2)},
        )
        self.assertEqual(events_again, ())
        self.assertEqual(alerts_again, ())


class StreamingWindowKpiTest(unittest.TestCase):
    def test_one_and_fifteen_minute_windows_separate_moving_and_stopped_buses(
        self,
    ) -> None:
        ref_time = datetime(2026, 12, 6, 8, 0, 0, tzinfo=timezone.utc)
        samples = [
            # Outside 1m window, inside 15m window
            TelemetrySample(
                bus_id="BUS-001",
                route_id="MLG-01",
                event_time=ref_time - timedelta(minutes=5),
                speed_kmh=30.0,
            ),
            # Inside 1m window: BUS-001 moving (> 1 km/h), BUS-002 stopped (<= 1 km/h)
            TelemetrySample(
                bus_id="BUS-001",
                route_id="MLG-01",
                event_time=ref_time - timedelta(seconds=10),
                speed_kmh=20.0,
            ),
            TelemetrySample(
                bus_id="BUS-002",
                route_id="MLG-02",
                event_time=ref_time - timedelta(seconds=5),
                speed_kmh=1.0,
            ),
            # Outside 15m window (ignored)
            TelemetrySample(
                bus_id="BUS-003",
                route_id="MLG-01",
                event_time=ref_time - timedelta(minutes=20),
                speed_kmh=50.0,
            ),
        ]

        kpi_1m = compute_window_kpi(samples, ref_time, window_minutes=1)
        self.assertEqual(kpi_1m.window_minutes, 1)
        self.assertEqual(kpi_1m.moving_buses, 1)
        self.assertEqual(kpi_1m.stopped_buses, 1)
        self.assertEqual(kpi_1m.sample_count, 2)
        self.assertAlmostEqual(kpi_1m.avg_speed_kmh, 10.5)

        kpi_15m = compute_window_kpi(samples, ref_time, window_minutes=15)
        self.assertEqual(kpi_15m.window_minutes, 15)
        self.assertEqual(kpi_15m.moving_buses, 1)
        self.assertEqual(kpi_15m.stopped_buses, 1)
        self.assertEqual(kpi_15m.sample_count, 3)
        self.assertAlmostEqual(kpi_15m.avg_speed_kmh, 17.0)


if __name__ == "__main__":
    unittest.main()
