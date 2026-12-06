import unittest
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from uuid import UUID

from storage.etl.telemetry import DIRTY_TYPES, transform_telemetry
from storage.postgresql.loader import load_telemetry_batch


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def execute(self, query, parameters):
        if "RETURNING terminal_key" in query:
            key = self.connection.terminal_keys.setdefault(
                parameters[0], len(self.connection.terminal_keys) + 1
            )
            self.result = (key,)
        elif "RETURNING route_key" in query:
            key = self.connection.route_keys.setdefault(
                parameters[0], len(self.connection.route_keys) + 1
            )
            self.result = (key,)
        elif "RETURNING bus_key" in query:
            key = self.connection.bus_keys.setdefault(
                parameters[0], len(self.connection.bus_keys) + 1
            )
            self.result = (key,)
        elif "INSERT INTO warehouse.dim_date" in query:
            self.connection.date_rows.append(parameters)
        elif "INSERT INTO warehouse.dim_time" in query:
            self.connection.time_rows.append(parameters)
        elif "INSERT INTO warehouse.fact_telemetry" in query:
            self.connection.telemetry_rows.append(parameters)
        elif "INSERT INTO warehouse.fact_stop_visit" in query:
            self.connection.stop_visit_rows.append(parameters)
        elif "INSERT INTO warehouse.fact_alert" in query:
            self.connection.alert_rows.append(parameters)
        elif "INSERT INTO warehouse.fact_data_quality" in query:
            self.connection.quality_rows.append(parameters)
        else:
            raise AssertionError(f"Unexpected SQL statement: {query}")

    def fetchone(self):
        return self.result


class FakeConnection:
    def __init__(self):
        self.terminal_keys = {}
        self.route_keys = {}
        self.bus_keys = {}
        self.date_rows = []
        self.time_rows = []
        self.telemetry_rows = []
        self.stop_visit_rows = []
        self.alert_rows = []
        self.quality_rows = []

    def transaction(self):
        return nullcontext()

    def cursor(self):
        return FakeCursor(self)


class WarehouseLoaderTests(unittest.TestCase):
    def setUp(self):
        self.timestamp = datetime(2026, 12, 3, 10, 4, 25, tzinfo=timezone.utc)
        self.master_data = {
            "terminals": [
                {
                    "stop_id": "T-01",
                    "stop_name": "Terminal A",
                    "latitude": -7.9,
                    "longitude": 112.6,
                    "geofence_radius_m": 50,
                    "verification_status": "coordinates_provided",
                },
                {
                    "stop_id": "T-02",
                    "stop_name": "Terminal B",
                    "latitude": -8.0,
                    "longitude": 112.6,
                    "geofence_radius_m": 50,
                    "verification_status": "coordinates_provided",
                },
            ],
            "routes": [
                {
                    "route_id": "R-01",
                    "route_name": "North-South",
                    "start_terminal_id": "T-01",
                    "end_terminal_id": "T-02",
                    "status": "active",
                }
            ],
            "buses": [{"bus_id": "BUS-R01-01", "route_id": "R-01"}],
        }
        self.result = transform_telemetry(
            [
                {
                    "message_id": "m1",
                    "bus_id": "BUS-R01-01",
                    "event_timestamp": self.timestamp,
                    "received_at": self.timestamp,
                    "payload": {
                        "route_id": "R-01",
                        "data": {
                            "lat": -7.95,
                            "lon": 112.6,
                            "speed_kmh": 20,
                            "occupancy": 12,
                        },
                    },
                },
                {
                    "message_id": "m1",
                    "bus_id": "BUS-R01-01",
                    "event_timestamp": self.timestamp + timedelta(seconds=1),
                    "received_at": self.timestamp + timedelta(seconds=1),
                    "payload": {
                        "route_id": "R-01",
                        "data": {"lat": -7.95, "lon": 112.6},
                    },
                },
            ],
            {**{dirty_type: 0 for dirty_type in DIRTY_TYPES}, "duplicate": 1},
        )

    def test_upserts_dimensions_unique_telemetry_and_quality_counts(self):
        connection = FakeConnection()
        window_start = self.timestamp - timedelta(days=7)
        window_end = self.timestamp

        counts = load_telemetry_batch(
            connection,
            self.result,
            self.master_data,
            UUID("2f418390-24da-4a2d-b1ef-81125281ab2a"),
            window_start,
            window_end,
        )

        self.assertEqual(
            counts,
            {
                "telemetry_rows_upserted": 1,
                "stop_visits_upserted": 0,
                "alerts_upserted": 0,
                "quality_rows_upserted": 4,
            },
        )
        self.assertEqual(len(connection.terminal_keys), 2)
        self.assertEqual(len(connection.route_keys), 1)
        self.assertEqual(len(connection.bus_keys), 1)
        self.assertEqual(connection.telemetry_rows[0][0], "m1")
        self.assertEqual(connection.telemetry_rows[0][3:5], (20261203, 1004))
        self.assertEqual(len(connection.quality_rows), 4)
        duplicate_row = next(
            row for row in connection.quality_rows if row[1] == "duplicate"
        )
        self.assertEqual(duplicate_row[5:8], (1, 1, 1))

    def test_loads_arrived_and_missed_terminal_visits_and_alerts(self):
        connection = FakeConnection()
        arrival = self.timestamp + timedelta(minutes=6)
        departure = arrival + timedelta(minutes=5)
        stop_visits = [
            {
                "visit_id": "visit-arrived",
                "bus_id": "BUS-R01-01",
                "route_id": "R-01",
                "terminal_id": "T-02",
                "scheduled_arrival_at": self.timestamp,
                "actual_arrival_at": arrival,
                "actual_departure_at": departure,
                "is_missed": False,
            },
            {
                "visit_id": "visit-missed",
                "bus_id": "BUS-R01-01",
                "route_id": "R-01",
                "terminal_id": "T-01",
                "scheduled_arrival_at": self.timestamp + timedelta(days=1),
                "actual_arrival_at": None,
                "actual_departure_at": None,
                "is_missed": True,
            },
        ]
        alerts = [
            {
                "alert_id": "alert-late-1",
                "alert_type": "late_arrival",
                "bus_id": "BUS-R01-01",
                "route_id": "R-01",
                "terminal_id": "T-02",
                "event_timestamp": arrival,
                "source_message_id": "m1",
                "details": {"delay_seconds": 360},
            }
        ]

        counts = load_telemetry_batch(
            connection,
            self.result,
            self.master_data,
            UUID("2f418390-24da-4a2d-b1ef-81125281ab2a"),
            self.timestamp,
            departure,
            stop_visits=stop_visits,
            alerts=alerts,
        )

        self.assertEqual(counts["stop_visits_upserted"], 2)
        self.assertEqual(counts["alerts_upserted"], 1)
        arrived, missed = connection.stop_visit_rows
        self.assertEqual(arrived[11:14], (False, False, 360))
        self.assertEqual(missed[11:14], (True, False, None))
        self.assertEqual(connection.alert_rows[0][0:2], ("alert-late-1", "late_arrival"))

    def test_rejects_visit_at_non_route_terminal(self):
        master_data = {
            **self.master_data,
            "terminals": [
                *self.master_data["terminals"],
                {
                    "stop_id": "T-03",
                    "stop_name": "Terminal C",
                    "latitude": -8.1,
                    "longitude": 112.6,
                    "geofence_radius_m": 50,
                    "verification_status": "coordinates_provided",
                },
            ],
        }
        stop_visit = {
            "visit_id": "visit-invalid-terminal",
            "bus_id": "BUS-R01-01",
            "route_id": "R-01",
            "terminal_id": "T-03",
            "scheduled_arrival_at": self.timestamp,
            "actual_arrival_at": self.timestamp,
            "is_missed": False,
        }

        with self.assertRaisesRegex(ValueError, "not an endpoint"):
            load_telemetry_batch(
                FakeConnection(),
                self.result,
                master_data,
                UUID("2f418390-24da-4a2d-b1ef-81125281ab2a"),
                self.timestamp,
                self.timestamp,
                stop_visits=[stop_visit],
            )

    def test_rejects_route_that_conflicts_with_bus_master_data(self):
        result = transform_telemetry(
            [
                {
                    "message_id": "m2",
                    "bus_id": "BUS-R01-01",
                    "event_timestamp": self.timestamp,
                    "received_at": self.timestamp,
                    "payload": {"route_id": "R-02", "data": {}},
                }
            ],
            {dirty_type: 0 for dirty_type in DIRTY_TYPES},
        )

        with self.assertRaisesRegex(ValueError, "does not match master route"):
            load_telemetry_batch(
                FakeConnection(),
                result,
                self.master_data,
                UUID("2f418390-24da-4a2d-b1ef-81125281ab2a"),
                self.timestamp,
                self.timestamp,
            )

    def test_rejects_naive_source_window(self):
        with self.assertRaisesRegex(ValueError, "must include a timezone"):
            load_telemetry_batch(
                FakeConnection(),
                self.result,
                self.master_data,
                UUID("2f418390-24da-4a2d-b1ef-81125281ab2a"),
                datetime(2026, 12, 3),
                self.timestamp,
            )


if __name__ == "__main__":
    unittest.main()
