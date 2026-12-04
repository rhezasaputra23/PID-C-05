import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from uuid import UUID

from storage.etl.pipeline import extract_telemetry_window, run_telemetry_batch


class FakeCursor:
    def __init__(self, documents):
        self.documents = documents
        self.sort_keys = None
        self.closed = False

    def sort(self, keys):
        self.sort_keys = keys
        return self

    def __iter__(self):
        return iter(self.documents)

    def close(self):
        self.closed = True


class FakeCollection:
    def __init__(self, documents):
        self.documents = documents
        self.query = None
        self.cursor = FakeCursor(documents)

    def find(self, query):
        self.query = query
        return self.cursor


class TelemetryPipelineTests(unittest.TestCase):
    def setUp(self):
        self.window_start = datetime(2026, 12, 3, 10, tzinfo=timezone.utc)
        self.window_end = self.window_start + timedelta(minutes=5)
        self.record = {
            "_id": "mongo-1",
            "message_id": "message-1",
            "bus_id": "BUS-R01-01",
            "event_timestamp": self.window_start + timedelta(minutes=1),
            "received_at": self.window_start + timedelta(minutes=1),
            "payload": {
                "route_id": "R-01",
                "data": {"lat": -7.9, "lon": 112.6},
            },
        }
        self.master_data = {
            "terminals": [],
            "routes": [],
            "buses": [],
        }
        self.injected_counts = {
            "missing_coordinates": 0,
            "gps_jump": 0,
            "duplicate": 0,
            "late_or_out_of_order": 0,
        }

    def test_extracts_half_open_window_in_stable_order_and_closes_cursor(self):
        collection = FakeCollection([self.record])

        records = extract_telemetry_window(
            collection, self.window_start, self.window_end
        )

        self.assertEqual(
            collection.query,
            {
                "event_timestamp": {
                    "$gte": self.window_start,
                    "$lt": self.window_end,
                }
            },
        )
        self.assertEqual(
            collection.cursor.sort_keys, [("event_timestamp", 1), ("_id", 1)]
        )
        self.assertEqual(records, [self.record])
        self.assertTrue(collection.cursor.closed)

    def test_can_extract_only_records_from_one_manifested_run(self):
        collection = FakeCollection([self.record])
        run_id = UUID("2f418390-24da-4a2d-b1ef-81125281ab2a")

        records = extract_telemetry_window(
            collection,
            self.window_start,
            self.window_end,
            run_id=run_id,
        )

        self.assertEqual(records, [self.record])
        self.assertEqual(
            collection.query,
            {
                "event_timestamp": {
                    "$gte": self.window_start,
                    "$lt": self.window_end,
                },
                "payload.run_id": str(run_id),
            },
        )

    def test_runs_transform_and_load_with_explicit_window_metadata(self):
        collection = FakeCollection([self.record])
        warehouse_connection = object()
        run_id = UUID("2f418390-24da-4a2d-b1ef-81125281ab2a")
        loader_counts = {
            "telemetry_rows_upserted": 1,
            "stop_visits_upserted": 0,
            "alerts_upserted": 0,
            "quality_rows_upserted": 4,
        }

        with patch(
            "storage.etl.pipeline.load_telemetry_batch",
            return_value=loader_counts,
        ) as load:
            result, counts = run_telemetry_batch(
                collection,
                warehouse_connection,
                self.master_data,
                run_id,
                self.window_start,
                self.window_end,
                self.injected_counts,
            )

        self.assertEqual(len(result.telemetry), 1)
        self.assertEqual(counts, loader_counts)
        load.assert_called_once()
        self.assertEqual(load.call_args.args[0], warehouse_connection)
        self.assertEqual(load.call_args.args[2], self.master_data)
        self.assertEqual(load.call_args.args[3], run_id)
        self.assertEqual(load.call_args.args[4:6], (self.window_start, self.window_end))
        self.assertEqual(load.call_args.kwargs, {"stop_visits": (), "alerts": ()})
        self.assertEqual(
            collection.query["payload.run_id"], str(run_id)
        )

    def test_rejects_naive_source_window_before_querying(self):
        collection = FakeCollection([self.record])
        naive_start = datetime(2026, 12, 3, 10)

        with self.assertRaisesRegex(ValueError, "must include a timezone"):
            extract_telemetry_window(collection, naive_start, self.window_end)

        self.assertIsNone(collection.query)


if __name__ == "__main__":
    unittest.main()
