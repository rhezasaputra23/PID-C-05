# MongoDB raw telemetry

`RawTelemetryStore` writes the complete incoming message to the `raw_telemetry`
collection and adds indexed metadata for historical queries. The payload is
kept unchanged under `payload`; duplicate message IDs are intentionally not
rejected here, so the raw store preserves duplicate deliveries for data-quality
reporting. Downstream processing uses `message_id` to detect and handle
duplicates as specified by the project.

The writer expects the shared telemetry contract to include non-empty
`message_id` and `bus_id` fields and a timezone-aware ISO 8601 `timestamp`.
These fields are defined by the project specification and route master data.

## Install and configure

Install the driver:

```powershell
$env:PYTHONPATH = "src"
python -m pip install -r src\storage\mongodb\requirements.txt
```

Set the connection settings in the PowerShell process that will run the
consumer. Keep real credentials in an untracked `.env`, not in source files:

```powershell
$env:MONGO_URI = "mongodb://<user>:<password>@127.0.0.1:27017/?authSource=admin"
$env:MONGO_DATABASE = "pid"
$env:MONGO_COLLECTION = "raw_telemetry"
```

Passwords with URI-reserved characters must be percent-encoded in `MONGO_URI`.
The helper reuses one `MongoClient` and its driver-default pool for the lifetime
of the consumer; it does not open a client for every message.

## Use from a consumer

```python
from storage.mongodb.raw_telemetry import RawTelemetryStore

store = RawTelemetryStore.connect_from_env()
try:
    store.save(message)
finally:
    store.close()
```

Create one store during consumer startup, reuse it for each message, and close
it during shutdown. `connect_from_env()` verifies connectivity and creates
non-unique indexes on `message_id`, `(bus_id, event_timestamp)`, and
`(event_timestamp, _id)` for deterministic batch-window extraction.
When running the example from the repository root, keep `PYTHONPATH=src` set
so Python can import the project packages.

The writer is persistence-only: it does not decide whether a message is late,
invalid, or a duplicate. Keep those classifications and their injected,
detected, and handled counts in the pipeline's data-quality processing.
