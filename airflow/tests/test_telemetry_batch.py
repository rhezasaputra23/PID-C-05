import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path


dag_directory = Path(__file__).resolve().parents[1] / "dags"
if not dag_directory.is_dir():
    dag_directory = Path("/opt/airflow/dags")
sys.path.insert(0, str(dag_directory))

from airflow.exceptions import AirflowFailException
from telemetry_batch import _get_window, _load_manifest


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
