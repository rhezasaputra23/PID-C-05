from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.data_quality import (
    DIRTY_TYPES,
    BusQualityState,
    validate_telemetry_message,
)
from bus_pipeline.simulator import (
    BusSchedule,
    DirtyDataConfig,
    DirtyDataInjector,
    RouteGeometry,
    fleet_messages,
)


BASE_TIME = datetime(2026, 12, 6, 7, 0, tzinfo=timezone.utc)
TEST_ROUTES = {
    "MLG-01": RouteGeometry(
        points=(
            (-7.9, 112.6),
            (-7.9, 112.61),
            (-7.91, 112.61),
            (-7.9, 112.6),
        ),
        cycle_duration_seconds=300,
    ),
    "MLG-02": RouteGeometry(
        points=(
            (-8.0, 112.5),
            (-8.0, 112.51),
            (-8.01, 112.51),
            (-8.0, 112.5),
        ),
        cycle_duration_seconds=300,
    ),
}
TEST_SCHEDULES = tuple(
    BusSchedule(
        bus_id=f"BUS-{bus_number:03d}",
        route_id="MLG-01" if bus_number <= 10 else "MLG-02",
        first_departure_seconds=7 * 60 * 60,
        service_end_seconds=21 * 60 * 60,
        repeat_interval_seconds=600,
    )
    for bus_number in range(1, 21)
)


def _sample_message(
    *,
    message_id: str = "BUS-001-1",
    timestamp: datetime = BASE_TIME,
    lat: float | None = -7.9,
    lon: float | None = 112.6,
) -> dict[str, object]:
    return {
        "message_id": message_id,
        "device_id": "GPS-001",
        "device_type": "telematics",
        "vehicle_id": "BUS-001",
        "route_id": "MLG-01",
        "timestamp": timestamp.isoformat(),
        "data": {
            "lat": lat,
            "lon": lon,
            "speed_kmh": 20.0,
            "heading": 90.0,
            "passengers_in": 0,
            "passengers_out": 0,
            "occupancy": 5,
        },
    }


class DirtyDataInjectionTest(unittest.TestCase):
    def test_seeded_injector_is_reproducible_and_tracks_all_four_types(self) -> None:
        config = DirtyDataConfig(seed=42, rate_per_type=0.15)
        injector_a = DirtyDataInjector(config)
        injector_b = DirtyDataInjector(config)

        batches_a = [
            fleet_messages(
                tick,
                BASE_TIME + timedelta(seconds=tick),
                TEST_ROUTES,
                TEST_SCHEDULES,
                dirty_injector=injector_a,
            )
            for tick in range(10)
        ]
        batches_b = [
            fleet_messages(
                tick,
                BASE_TIME + timedelta(seconds=tick),
                TEST_ROUTES,
                TEST_SCHEDULES,
                dirty_injector=injector_b,
            )
            for tick in range(10)
        ]

        self.assertEqual(batches_a, batches_b)
        self.assertEqual(injector_a.injected_counts, injector_b.injected_counts)
        self.assertEqual(set(injector_a.injected_counts), set(DIRTY_TYPES))
        for dirty_type in DIRTY_TYPES:
            self.assertGreater(
                injector_a.injected_counts[dirty_type],
                0,
                f"Expected at least one {dirty_type} injection",
            )


class DirtyDataValidationTest(unittest.TestCase):
    def test_missing_and_zero_coordinates_are_quarantined(self) -> None:
        initial = BusQualityState(
            last_valid_time=BASE_TIME - timedelta(seconds=1),
            last_valid_lat=-7.9,
            last_valid_lon=112.6,
        )
        null_result = validate_telemetry_message(
            _sample_message(lat=None, lon=None),
            initial,
            is_duplicate=False,
            reference_time=BASE_TIME,
        )
        zero_result = validate_telemetry_message(
            _sample_message(message_id="BUS-001-2", lat=0.0, lon=0.0),
            initial,
            is_duplicate=False,
            reference_time=BASE_TIME,
        )

        self.assertFalse(null_result.is_valid)
        self.assertEqual(null_result.dirty_type, "missing_coordinates")
        self.assertEqual(null_result.disposition, "quarantined_missing_coordinates")
        self.assertEqual(null_result.next_state, initial)

        self.assertFalse(zero_result.is_valid)
        self.assertEqual(zero_result.dirty_type, "missing_coordinates")
        self.assertEqual(zero_result.disposition, "quarantined_missing_coordinates")
        self.assertEqual(zero_result.next_state, initial)

    def test_gps_jump_above_60_kmh_is_excluded(self) -> None:
        initial = BusQualityState(
            last_valid_time=BASE_TIME,
            last_valid_lat=-7.9,
            last_valid_lon=112.6,
        )
        # +0.05 deg latitude in 1 second is ~5.5 km/s (~20,000 km/h >> 60 km/h)
        jump_result = validate_telemetry_message(
            _sample_message(
                message_id="BUS-001-jump",
                timestamp=BASE_TIME + timedelta(seconds=1),
                lat=-7.85,
                lon=112.6,
            ),
            initial,
            is_duplicate=False,
            reference_time=BASE_TIME + timedelta(seconds=1),
        )

        self.assertFalse(jump_result.is_valid)
        self.assertEqual(jump_result.dirty_type, "gps_jump")
        self.assertEqual(jump_result.disposition, "excluded_gps_jump")
        self.assertEqual(jump_result.next_state, initial)

    def test_duplicate_message_id_is_dropped(self) -> None:
        initial = BusQualityState(
            last_valid_time=BASE_TIME,
            last_valid_lat=-7.9,
            last_valid_lon=112.6,
        )
        dup_result = validate_telemetry_message(
            _sample_message(
                message_id="BUS-001-dup",
                timestamp=BASE_TIME + timedelta(seconds=1),
            ),
            initial,
            is_duplicate=True,
            reference_time=BASE_TIME + timedelta(seconds=1),
        )

        self.assertFalse(dup_result.is_valid)
        self.assertEqual(dup_result.dirty_type, "duplicate")
        self.assertEqual(dup_result.disposition, "deduplicated_drop")
        self.assertEqual(dup_result.next_state, initial)

    def test_late_message_beyond_two_minutes_is_retained_raw_only(self) -> None:
        initial = BusQualityState()
        late_result = validate_telemetry_message(
            _sample_message(
                message_id="BUS-001-late",
                timestamp=BASE_TIME - timedelta(seconds=180),
            ),
            initial,
            is_duplicate=False,
            reference_time=BASE_TIME,
        )

        self.assertFalse(late_result.is_valid)
        self.assertEqual(late_result.dirty_type, "late_out_of_order")
        self.assertEqual(late_result.disposition, "retained_raw_only_late")
        self.assertEqual(late_result.next_state, initial)

    def test_valid_message_advances_state(self) -> None:
        initial = BusQualityState(
            last_valid_time=BASE_TIME,
            last_valid_lat=-7.9,
            last_valid_lon=112.6,
        )
        valid_result = validate_telemetry_message(
            _sample_message(
                message_id="BUS-001-ok",
                timestamp=BASE_TIME + timedelta(seconds=1),
                lat=-7.90005,
                lon=112.6,
            ),
            initial,
            is_duplicate=False,
            reference_time=BASE_TIME + timedelta(seconds=1),
        )

        self.assertTrue(valid_result.is_valid)
        self.assertIsNone(valid_result.dirty_type)
        self.assertEqual(valid_result.disposition, "accepted")
        self.assertEqual(
            valid_result.next_state.last_valid_time,
            BASE_TIME + timedelta(seconds=1),
        )


if __name__ == "__main__":
    unittest.main()
