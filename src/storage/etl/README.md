# Pandas telemetry ETL and data quality

`transform_telemetry()` normalizes raw MongoDB documents into a Pandas
DataFrame and returns a per-type data-quality report. It expects the document
envelope written by `src/storage/mongodb/raw_telemetry.py`; telemetry fields may be
at the payload root or inside its `data` object.

The four simulator dirty types are missing/unusable coordinates (including
`0,0`), GPS jumps
over 60 km/h, duplicate `message_id` values, and late/out-of-order event
timestamps. Pass the simulator's injected counters as `injected_counts`;
the ETL deliberately rejects missing or incomplete counters instead of
reporting an invented zero. Detection and handling counts are calculated from
the raw records.

## Disposition

- Missing or invalid coordinates remain in historical output but are excluded
  from real-time position candidates.
- A GPS jump is retained for audit and excluded from real-time processing and
  subsequent jump calculations until a valid reading is accepted.
- Duplicate deliveries remain in the returned frame for audit; only the first
  occurrence of a message ID is eligible for analytics.
- Out-of-order records remain available historically. Records more than 120
  seconds behind the latest previously received event for that bus are marked
  late and excluded from real-time processing. A more recent out-of-order
  record may contribute to a streaming window, but cannot move the current
  position backward.

Ordering and lateness are determined using the stored `received_at` sequence
and each bus's greatest prior event timestamp. Naive datetimes read from
MongoDB BSON are interpreted as UTC. This batch transform does not replace
Spark's event-time watermark handling.

`run_telemetry_batch()` reads MongoDB documents for a half-open event-time
window, runs this transform, and passes the result to the PostgreSQL warehouse
loader. The caller supplies open database handles, MySQL master-data records,
the simulator's run ID, and its injected-count manifest; the function does
not invent missing metadata. Extraction also filters on `payload.run_id`, so
repeated backfills do not mix records from separate simulator runs. Optional
normalized stop-visit and alert records are passed through to the warehouse
loader.

## Validate

```powershell
$env:PYTHONPATH = "src"
python -m pip install -r src\storage\etl\requirements.txt
python -m unittest discover -s src\storage\etl\tests -v
```

The live Spark streaming sink detects terminal arrival and departure using
the configured route geofences, records visits and late or missed-stop alerts
in MongoDB/PostgreSQL, and exposes alerts through the dashboard API. Airflow
loads those run-scoped records into `warehouse.fact_stop_visit` and
`warehouse.fact_alert` together with the telemetry batch.

## Airflow batch orchestration

The `telemetry_batch_to_warehouse` DAG runs daily and reads one manifest from
the MongoDB `data_quality_manifests` collection for each half-open event-time
window. A manifest must contain:

```json
{
  "run_id": "2f418390-24da-4a2d-b1ef-81125281ab2a",
  "window_start": "2026-12-03T00:00:00Z",
  "window_end": "2026-12-04T00:00:00Z",
  "injected_counts": {
    "missing_coordinates": 0,
    "gps_jump": 0,
    "duplicate": 0,
    "late_or_out_of_order": 0
  }
}
```

The manifest window must match the DAG data interval exactly. Missing manifests,
invalid UUIDs, and incomplete injected counts fail the task; the DAG does not
invent zero counts. For a manual backfill, pass both `window_start` and
`window_end` in `dag_run.conf` and ensure the matching manifest already exists.
The DAG is paused on creation so the team can review the manifest contract
before scheduled runs begin. It also extracts stop visits and alerts matching
the manifest run ID and time window.

The Docker Compose setup initializes a separate Airflow metadata database,
loads route master data into MySQL, and starts the Airflow webserver and
scheduler. The route JSON files under `src/data/routes/` are required inputs and
must be included in the repository.
