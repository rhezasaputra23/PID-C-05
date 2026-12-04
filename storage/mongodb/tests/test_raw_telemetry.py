import unittest
from datetime import datetime, timezone

from storage.mongodb.raw_telemetry import RawTelemetryStore


class FakeInsertResult:
    inserted_id = "inserted-id"


class FakeCollection:
    def __init__(self):
        self.documents = []
        self.indexes = []

    def insert_one(self, document):
        self.documents.append(document)
        return FakeInsertResult()

    def create_index(self, keys, **options):
        self.indexes.append((keys, options))


class RawTelemetryStoreTests(unittest.TestCase):
    def setUp(self):
        self.collection = FakeCollection()
        self.store = RawTelemetryStore(self.collection)
        self.message = {
            "message_id": "msg-1",
            "bus_id": "BUS-R01-01",
            "timestamp": "2026-12-03T10:00:00Z",
            "data": {"lat": -7.935205, "lon": 112.658384},
        }

    def test_save_preserves_payload_and_normalizes_timestamp(self):
        inserted_id = self.store.save(self.message)

        self.assertEqual(inserted_id, "inserted-id")
        saved = self.collection.documents[0]
        self.assertEqual(saved["payload"], self.message)
        self.assertEqual(saved["message_id"], "msg-1")
        self.assertEqual(saved["bus_id"], "BUS-R01-01")
        self.assertEqual(
            saved["event_timestamp"],
            datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc),
        )
        self.assertIsNotNone(saved["received_at"].tzinfo)

    def test_duplicate_deliveries_are_both_retained(self):
        self.store.save(self.message)
        self.store.save(self.message)

        self.assertEqual(len(self.collection.documents), 2)

    def test_rejects_missing_identity_or_timezone(self):
        for invalid in (
            {**self.message, "message_id": ""},
            {**self.message, "bus_id": None},
            {**self.message, "timestamp": "2026-12-03T10:00:00"},
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    self.store.save(invalid)

    def test_creates_non_unique_lookup_indexes(self):
        self.store.ensure_indexes()

        self.assertEqual(
            [options["name"] for _, options in self.collection.indexes],
            [
                "ix_raw_message_id",
                "ix_raw_bus_event_timestamp",
                "ix_raw_event_timestamp_id",
            ],
        )


if __name__ == "__main__":
    unittest.main()
