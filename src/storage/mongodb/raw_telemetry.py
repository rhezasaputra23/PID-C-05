import copy
import os
from datetime import datetime, timezone
from typing import Any, Mapping


class RawTelemetryStore:
    """Append raw telemetry documents to MongoDB without deduplicating them."""

    def __init__(self, collection: Any, client: Any = None) -> None:
        self._collection = collection
        self._client = client

    @classmethod
    def connect_from_env(cls) -> "RawTelemetryStore":
        uri = os.environ.get("MONGO_URI")
        database = os.environ.get("MONGO_DATABASE", "pid")
        collection_name = os.environ.get("MONGO_COLLECTION", "raw_telemetry")
        if not uri:
            raise RuntimeError("Set MONGO_URI before connecting to MongoDB")

        try:
            from pymongo import MongoClient
        except ImportError as error:
            raise RuntimeError(
                "MongoDB driver is missing; install src/storage/mongodb/requirements.txt"
            ) from error

        client = MongoClient(uri)
        try:
            client.admin.command("ping")
            store = cls(client[database][collection_name], client)
            store.ensure_indexes()
        except Exception:
            client.close()
            raise
        return store

    def ensure_indexes(self) -> None:
        self._collection.create_index("message_id", name="ix_raw_message_id")
        self._collection.create_index(
            [("bus_id", 1), ("event_timestamp", 1)],
            name="ix_raw_bus_event_timestamp",
        )
        self._collection.create_index(
            [("event_timestamp", 1), ("_id", 1)],
            name="ix_raw_event_timestamp_id",
        )

    def save(self, message: Mapping[str, Any]) -> Any:
        message_id = message.get("message_id")
        bus_id = message.get("bus_id")
        event_timestamp = _parse_timestamp(message.get("timestamp"))
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("Telemetry message must have a non-empty message_id")
        if not isinstance(bus_id, str) or not bus_id.strip():
            raise ValueError("Telemetry message must have a non-empty bus_id")

        document = {
            "message_id": message_id,
            "bus_id": bus_id,
            "event_timestamp": event_timestamp,
            "received_at": datetime.now(timezone.utc),
            "payload": copy.deepcopy(dict(message)),
        }
        result = self._collection.insert_one(document)
        return result.inserted_id

    def close(self) -> None:
        if self._client is not None:
            self._client.close()


def _parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError as error:
            raise ValueError("Telemetry timestamp must be ISO 8601") from error
    else:
        raise ValueError("Telemetry timestamp must be a datetime or ISO 8601 string")

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("Telemetry timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)
