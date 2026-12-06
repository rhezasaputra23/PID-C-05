# PostgreSQL warehouse

The PostgreSQL warehouse uses a star schema for bus telemetry, terminal visits,
alerts, and data-quality run counts. Dimensions cover date, time, bus, route,
and terminal. The current route configuration contains terminals only, so the
stop-visit fact references `dim_terminal`; it does not invent intermediate
stops.

## Create the warehouse schema

Create the configured database, then apply the schema:

```powershell
Get-Content -Raw src\storage\postgresql\schema.sql |
  psql --host=127.0.0.1 --username=<your-user> --dbname=<your-database>
```

The application role needs permission to create the `warehouse` schema and
tables. Store credentials in local environment configuration, not in Git.

Install the Python database driver and set `POSTGRES_DSN` in the process
running the loader:

```powershell
$env:PYTHONPATH = "src"
python -m pip install -r src\storage\postgresql\requirements.txt
$env:POSTGRES_DSN = "postgresql://<user>:<password>@127.0.0.1:5432/<database>"
```

`load_telemetry_batch()` upserts date, time, bus, route, and terminal
dimensions before loading facts. It is idempotent by `message_id` and `(run_id,
dirty_type)`. Duplicate deliveries remain preserved in MongoDB, are excluded
from telemetry facts after detection, and are counted in `fact_data_quality`.
`load_telemetry_batch_from_env()` opens a PostgreSQL connection using
`POSTGRES_DSN`.

The loader also accepts optional normalized `stop_visits` and `alerts`
iterables. A stop-visit record contains `visit_id`, `bus_id`, `route_id`,
`terminal_id`, `scheduled_arrival_at`, `actual_arrival_at`,
`actual_departure_at`, and boolean `is_missed`. Missed visits must have no
actual arrival or departure; observed visits derive delay and on-time status
from their timestamps. Each terminal must be an endpoint of the bus's master
route.

An alert record contains `alert_id`, `alert_type`, `bus_id`, `route_id`,
`event_timestamp`, and optional `terminal_id`, `source_message_id`, and
`details`. Supported alert types are `late_arrival`, `missed_stop`, and
`route_deviation`. Stop visits and alerts are upserted in the same transaction
as telemetry and quality counts. These are the loader's normalized input
shapes; the streaming producer still needs to provide and validate the event
mapping.

## Seven-day route performance

Run `src/storage/postgresql/queries/route_performance.sql` to rank routes by on-time arrival rate.
The denominator includes every scheduled terminal visit, including missed
visits; missed visits are reported separately and are never counted on time.
Average delay is calculated only for observed arrivals.

`fact_stop_visit` has one row per bus, terminal, and scheduled arrival. The
upstream event producer must supply the scheduled arrival timestamp and mark
missed visits after the project-defined ten-minute grace period. The current
master data contains initial terminal departures but not intermediate-stop
arrival schedules, so warehouse results are only valid for visit schedules
that are actually provided by the event producer.

This schema and query are design artifacts until PostgreSQL, the Airflow
loader, and upstream stop/alert event feeds are connected and integration
tested. The loader accepts the deterministic Pandas result, master-data
records, and optional normalized stop-visit/alert records; the Airflow DAG
still needs the simulator's run ID and injected-count manifest contract.
