from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.signature import (
    BusSchedule,
    RouteStop,
    ScheduledVisit,
    SignatureCatalog,
    SignatureRoute,
    SignatureState,
    evaluate_position,
)


BASE_TIME = datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc)
STOP_A = RouteStop("A", "Terminal A", -8.0, 112.6)
STOP_B = RouteStop("B", "Halte B", -8.0, 112.61)
ROUTE = SignatureRoute(
    route_id="MLG-01",
    geometry=((-8.0, 112.6), (-8.0, 112.61), (-8.0, 112.6)),
    cycle_duration_seconds=600,
    visits=(
        ScheduledVisit("A", 1, 0),
        ScheduledVisit("B", 2, 300),
        ScheduledVisit("A", 3, 600),
    ),
)
SCHEDULE = BusSchedule(
    bus_id="BUS-001",
    route_id="MLG-01",
    first_departure_seconds=7 * 60 * 60,
    service_end_seconds=22 * 60 * 60,
    repeat_interval_seconds=3600,
)
CATALOG = SignatureCatalog(
    routes={"MLG-01": ROUTE},
    stops_by_route={"MLG-01": (STOP_A, STOP_B)},
    schedules={"BUS-001": SCHEDULE},
)


def message(
    event_time: datetime,
    latitude: float,
    longitude: float,
    message_id: str,
) -> dict[str, object]:
    return {
        "message_id": message_id,
        "vehicle_id": "BUS-001",
        "route_id": "MLG-01",
        "timestamp": event_time.isoformat(),
        "data": {"lat": latitude, "lon": longitude},
    }


class SignatureDetectionTest(unittest.TestCase):
    def test_geofence_generates_departure_only_after_leaving_fifty_metres(self) -> None:
        initialized = evaluate_position(
            message(BASE_TIME, STOP_A.latitude, STOP_A.longitude, "m1"),
            CATALOG,
            SignatureState(),
        )
        inside = evaluate_position(
            message(BASE_TIME + timedelta(seconds=1), -7.9996, 112.6, "m2"),
            CATALOG,
            initialized.state,
        )
        outside = evaluate_position(
            message(BASE_TIME + timedelta(seconds=2), -7.9994, 112.6, "m3"),
            CATALOG,
            inside.state,
        )

        self.assertEqual(inside.events, ())
        self.assertEqual(
            [(event.event_type, event.stop_id) for event in outside.events],
            [("departure", "A")],
        )

    def test_stop_visits_emit_events_and_late_arrival_alert(self) -> None:
        state = SignatureState()
        state = evaluate_position(
            message(BASE_TIME, STOP_A.latitude, STOP_A.longitude, "m1"),
            CATALOG,
            state,
        ).state
        departed = evaluate_position(
            message(BASE_TIME + timedelta(minutes=6), -8.0, 112.605, "m2"),
            CATALOG,
            state,
        )
        arrived = evaluate_position(
            message(
                BASE_TIME + timedelta(minutes=11),
                STOP_B.latitude,
                STOP_B.longitude,
                "m3",
            ),
            CATALOG,
            departed.state,
        )

        self.assertEqual(
            [(event.event_type, event.stop_id) for event in departed.events],
            [("departure", "A")],
        )
        self.assertEqual(
            [(event.event_type, event.stop_id) for event in arrived.events],
            [("arrival", "B")],
        )
        self.assertEqual(arrived.events[0].delay_seconds, 360)
        self.assertEqual(
            [alert.alert_type for alert in arrived.alerts],
            ["late_arrival"],
        )

    def test_arrival_exactly_five_minutes_late_is_not_alerted(self) -> None:
        initialized = evaluate_position(
            message(BASE_TIME, STOP_A.latitude, STOP_A.longitude, "m1"),
            CATALOG,
            SignatureState(),
        )
        departed = evaluate_position(
            message(BASE_TIME + timedelta(minutes=6), -8.0, 112.605, "m2"),
            CATALOG,
            initialized.state,
        )
        arrived = evaluate_position(
            message(
                BASE_TIME + timedelta(minutes=10),
                STOP_B.latitude,
                STOP_B.longitude,
                "m3",
            ),
            CATALOG,
            departed.state,
        )

        self.assertEqual(arrived.events[0].delay_seconds, 300)
        self.assertEqual(arrived.alerts, ())

    def test_route_deviation_alert_requires_two_valid_readings_and_resolves(self) -> None:
        state = SignatureState()
        off_route = message(BASE_TIME, -8.01, 112.605, "m1")
        first = evaluate_position(off_route, CATALOG, state)
        second = evaluate_position(
            message(BASE_TIME + timedelta(seconds=1), -8.01, 112.605, "m2"),
            CATALOG,
            first.state,
        )
        recovered = evaluate_position(
            message(BASE_TIME + timedelta(seconds=2), -8.0, 112.605, "m3"),
            CATALOG,
            second.state,
        )

        self.assertEqual(first.alerts, ())
        self.assertEqual(
            [alert.alert_type for alert in second.alerts],
            ["route_deviation"],
        )
        self.assertEqual(recovered.resolved_alerts, ("route_deviation",))

    def test_out_of_order_reading_does_not_change_signature_state(self) -> None:
        first = evaluate_position(
            message(BASE_TIME, STOP_A.latitude, STOP_A.longitude, "m1"),
            CATALOG,
            SignatureState(),
        )
        stale = evaluate_position(
            message(BASE_TIME - timedelta(seconds=1), -8.0, 112.605, "old"),
            CATALOG,
            first.state,
        )

        self.assertEqual(stale.events, ())
        self.assertEqual(stale.alerts, ())
        self.assertEqual(stale.state, first.state)


if __name__ == "__main__":
    unittest.main()
