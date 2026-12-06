from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.simulator import BusSchedule, RouteGeometry, fleet_messages


BASE_TIME = datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc)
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


class FleetSimulatorTest(unittest.TestCase):
    def test_fleet_contains_twenty_buses_across_two_master_routes(self) -> None:
        messages = fleet_messages(0, BASE_TIME, TEST_ROUTES, TEST_SCHEDULES)

        self.assertEqual(len(messages), 20)
        self.assertEqual(
            len({message["vehicle_id"] for message in messages}),
            20,
        )
        self.assertEqual(
            {message["route_id"] for message in messages},
            {"MLG-01", "MLG-02"},
        )
        self.assertEqual(
            {
                route_id: sum(
                    message["route_id"] == route_id for message in messages
                )
                for route_id in ("MLG-01", "MLG-02")
            },
            {"MLG-01": 10, "MLG-02": 10},
        )
        self.assertTrue(
            all(
                0 <= message["data"]["occupancy"] <= 40
                and 0 <= message["data"]["speed_kmh"] <= 60
                for message in messages
            )
        )

    def test_bus_position_changes_on_the_next_tick(self) -> None:
        first = fleet_messages(0, BASE_TIME, TEST_ROUTES, TEST_SCHEDULES)
        second = fleet_messages(
            1,
            BASE_TIME + timedelta(seconds=1),
            TEST_ROUTES,
            TEST_SCHEDULES,
        )

        first_bus = first[0]["data"]
        second_bus = second[0]["data"]
        self.assertNotEqual(
            (first_bus["lat"], first_bus["lon"]),
            (second_bus["lat"], second_bus["lon"]),
        )
        self.assertNotEqual(first[0]["message_id"], second[0]["message_id"])

    def test_bus_starts_at_its_scheduled_route_origin(self) -> None:
        messages = fleet_messages(0, BASE_TIME, TEST_ROUTES, TEST_SCHEDULES)

        self.assertEqual(messages[0]["data"]["lat"], -7.9)
        self.assertEqual(messages[0]["data"]["lon"], 112.6)

    def test_bus_waits_at_terminal_between_scheduled_cycles(self) -> None:
        dwell_time = BASE_TIME + timedelta(seconds=330)
        messages = fleet_messages(0, dwell_time, TEST_ROUTES, TEST_SCHEDULES)

        self.assertEqual(messages[0]["data"]["lat"], -7.9)
        self.assertEqual(messages[0]["data"]["lon"], 112.6)
        self.assertEqual(messages[0]["data"]["speed_kmh"], 0)


if __name__ == "__main__":
    unittest.main()
