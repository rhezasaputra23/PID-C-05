import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path


dag_directory = Path(__file__).resolve().parents[1] / "dags"
if not dag_directory.is_dir():
    dag_directory = Path("/opt/airflow/dags")
sys.path.insert(0, str(dag_directory))

from airflow.exceptions import AirflowFailException
from telemetry_batch import _get_window, _load_manifest, _process_batch


class FakeManifestCollection:
    def __init__(self, manifest):
        self.manifest = manifest
        self.index = None
        self.query = None

    def create_index(self, keys, **options):
        self.index = (keys, options)

    def find_one(self, query):
        self.query = query
        return self.manifest


class TelemetryBatchTests(unittest.TestCase):
    def setUp(self):
        self.window_start = datetime(2026, 12, 3, tzinfo=timezone.utc)
        self.window_end = datetime(2026, 12, 4, tzinfo=timezone.utc)
        self.manifest = {
            "run_id": "2f418390-24da-4a2d-b1ef-81125281ab2a",
            "window_start": self.window_start,
            "window_end": self.window_end,
            "injected_counts": {
                "missing_coordinates": 0,
                "gps_jump": 0,
                "duplicate": 0,
                "late_or_out_of_order": 0,
            },
        }

    def test_loads_manifest_for_exact_window_and_validates_required_metadata(self):
        collection = FakeManifestCollection(self.manifest)

        result = _load_manifest(collection, self.window_start, self.window_end)

        self.assertEqual(result, self.manifest)
        self.assertEqual(
            collection.query,
            {"window_start": self.window_start, "window_end": self.window_end},
        )
        self.assertTrue(collection.index[1]["unique"])

    def test_fails_when_window_has_no_manifest(self):
        collection = FakeManifestCollection(None)

        with self.assertRaisesRegex(AirflowFailException, "No data-quality manifest"):
            _load_manifest(collection, self.window_start, self.window_end)

    def test_fails_when_injected_counts_are_incomplete(self):
        manifest = {
            **self.manifest,
            "injected_counts": {"duplicate": 0},
        }

        with self.assertRaisesRegex(AirflowFailException, "injected_counts"):
            _load_manifest(
                FakeManifestCollection(manifest),
                self.window_start,
                self.window_end,
            )

    def test_process_batch_passes_manifest_events_to_warehouse_loader(self):
        from unittest.mock import patch

        class EventCollection:
            def __init__(self, records):
                self.records = records
                self.query = None

            def find(self, query):
                self.query = query
                return list(self.records)

        class Database(dict):
            pass

        database = Database()
        database["manifests"] = FakeManifestCollection(self.manifest)
        database["raw"] = object()
        database["stop_visits"] = EventCollection([{
            "_id": "visit", "visit_id": "v1", "is_missed": False,
        }])
        database["alerts"] = EventCollection([{"_id": "alert", "alert_id": "a1"}])
        class Mongo:
            admin = type("Admin", (), {"command": lambda *_: None})()
            def __getitem__(self, _): return database
            def close(self): pass
        class MySQL:
            def close(self): pass

        context = {
            "dag_run": type("DagRun", (), {"conf": {}})(),
            "data_interval_start": self.window_start,
            "data_interval_end": self.window_end,
        }
        captured = {}
        def capture(*args, **kwargs):
            captured.update(kwargs)
            return None, {"alerts_upserted": 1}

        with patch.dict("os.environ", {
            "MONGO_URI": "mongodb://unused", "MONGO_DATABASE": "pid",
            "MONGO_MANIFEST_COLLECTION": "manifests", "MONGO_COLLECTION": "raw",
            "POSTGRES_DSN": "postgresql://unused",
        }), patch("telemetry_batch.MongoClient", return_value=Mongo()), \
             patch("telemetry_batch.connect_mysql_from_env", return_value=MySQL()), \
             patch("telemetry_batch.read_master_data", return_value={"buses": [], "routes": [], "terminals": []}), \
             patch("telemetry_batch.psycopg.connect"), \
             patch("telemetry_batch.run_telemetry_batch", side_effect=capture):
            result = _process_batch(context)

        expected_query = {
            "run_id": self.manifest["run_id"],
            "scheduled_arrival_at": {"$gte": self.window_start, "$lt": self.window_end},
        }
        self.assertEqual(result, {"alerts_upserted": 1})
        self.assertEqual(database["stop_visits"].query, expected_query)
        self.assertEqual(database["alerts"].query, {
            "run_id": self.manifest["run_id"],
            "event_timestamp": {"$gte": self.window_start, "$lt": self.window_end},
        })
        self.assertEqual(
            captured["stop_visits"],
            [{"visit_id": "v1", "is_missed": False}],
        )
        self.assertEqual(captured["alerts"], [{"alert_id": "a1"}])

    def test_manual_window_requires_both_bounds_and_positive_duration(self):
        context = {
            "data_interval_start": self.window_start,
            "data_interval_end": self.window_end,
        }

        start, end = _get_window(
            {
                "window_start": "2026-12-03T07:00:00+07:00",
                "window_end": "2026-12-04T07:00:00+07:00",
            },
            context,
        )
        self.assertEqual((start, end), (self.window_start, self.window_end))

        with self.assertRaisesRegex(AirflowFailException, "both window_start"):
            _get_window({"window_start": "2026-12-03T00:00:00Z"}, context)

        with self.assertRaisesRegex(AirflowFailException, "positive duration"):
            _get_window(
                {
                    "window_start": "2026-12-04T00:00:00Z",
                    "window_end": "2026-12-03T00:00:00Z",
                },
                context,
            )


if __name__ == "__main__":
    unittest.main()
