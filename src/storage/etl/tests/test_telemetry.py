import unittest
from datetime import datetime, timedelta, timezone

from storage.etl.telemetry import DIRTY_TYPES, transform_telemetry


ZERO_INJECTIONS = {dirty_type: 0 for dirty_type in DIRTY_TYPES}


def make_record(
    message_id,
    event_time,
    received_at,
    *,
    bus_id="BUS-R01-01",
    lat=-7.935205,
    lon=112.658384,
):
    return {
        "message_id": message_id,
        "bus_id": bus_id,
        "event_timestamp": event_time,
        "received_at": received_at,
        "payload": {
            "route_id": "R-01",
            "data": {"lat": lat, "lon": lon, "speed_kmh": 20, "occupancy": 10},
        },
    }


class TelemetryETLTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)

    def test_detects_missing_coordinates_and_reports_injected_counts(self):
        result = transform_telemetry(
            [
                make_record("m1", self.start, self.start, lat=None),
                make_record(
                    "m2",
                    self.start + timedelta(seconds=1),
                    self.start + timedelta(seconds=1),
                    lat=0,
                    lon=0,
                ),
                make_record(
                    "m3",
                    self.start + timedelta(seconds=2),
                    self.start + timedelta(seconds=2),
                ),
            ],
            {**ZERO_INJECTIONS, "missing_coordinates": 2},
        )

        self.assertEqual(
            result.telemetry["is_missing_coordinates"].tolist(),
            [True, True, False],
        )
        self.assertFalse(result.telemetry.iloc[0]["is_realtime_eligible"])
        self.assertFalse(result.telemetry.iloc[1]["is_realtime_eligible"])
        counts = result.quality_counts.set_index("dirty_type")
        self.assertEqual(counts.loc["missing_coordinates", "injected_count"], 2)
        self.assertEqual(counts.loc["missing_coordinates", "detected_count"], 2)
        self.assertEqual(counts.loc["missing_coordinates", "handled_count"], 2)

    def test_keeps_duplicate_raw_rows_but_excludes_repeat_from_analytics(self):
        result = transform_telemetry(
            [
                make_record("same", self.start, self.start),
                make_record(
                    "same",
                    self.start + timedelta(seconds=1),
                    self.start + timedelta(seconds=1),
                ),
            ],
            {**ZERO_INJECTIONS, "duplicate": 1},
        )

        self.assertEqual(len(result.telemetry), 2)
        self.assertEqual(result.telemetry["is_duplicate"].tolist(), [False, True])
        self.assertFalse(result.telemetry.iloc[1]["is_historical_eligible"])

    def test_detects_and_excludes_impossible_gps_jump(self):
        result = transform_telemetry(
            [
                make_record("m1", self.start, self.start),
                make_record(
                    "m2",
                    self.start + timedelta(seconds=1),
                    self.start + timedelta(seconds=1),
                    lat=-7.934205,
                ),
            ],
            {**ZERO_INJECTIONS, "gps_jump": 1},
        )

        self.assertTrue(result.telemetry.iloc[1]["is_gps_jump"])
        self.assertFalse(result.telemetry.iloc[1]["is_realtime_eligible"])

    def test_tolerates_recent_out_of_order_but_rejects_late_record_for_live_state(self):
        result = transform_telemetry(
            [
                make_record("m1", self.start, self.start),
                make_record(
                    "m2",
                    self.start + timedelta(minutes=5),
                    self.start + timedelta(minutes=5),
                ),
                make_record(
                    "m3",
                    self.start + timedelta(minutes=4),
                    self.start + timedelta(minutes=6),
                ),
                make_record(
                    "m4",
                    self.start + timedelta(minutes=1),
                    self.start + timedelta(minutes=7),
                ),
            ],
            {**ZERO_INJECTIONS, "late_or_out_of_order": 2},
        )

        self.assertTrue(result.telemetry.iloc[2]["is_out_of_order"])
        self.assertFalse(result.telemetry.iloc[2]["is_late"])
        self.assertTrue(result.telemetry.iloc[2]["is_realtime_eligible"])
        self.assertFalse(result.telemetry.iloc[2]["is_current_position_candidate"])
        self.assertTrue(result.telemetry.iloc[3]["is_late"])
        self.assertFalse(result.telemetry.iloc[3]["is_realtime_eligible"])
        self.assertTrue(result.telemetry.iloc[3]["is_historical_eligible"])

    def test_requires_explicit_complete_injection_manifest(self):
        with self.assertRaises(ValueError):
            transform_telemetry([], {"duplicate": 0})


if __name__ == "__main__":
    unittest.main()
