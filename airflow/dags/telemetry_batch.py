import logging
import os
from datetime import datetime, timezone
from typing import Any, Mapping
from uuid import UUID

import pendulum
import psycopg
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.python import get_current_context
from pymongo import MongoClient

from storage.etl.pipeline import run_telemetry_batch
from storage.mysql.load_master_data import connect_mysql_from_env, read_master_data


LOGGER = logging.getLogger(__name__)
MANIFEST_FIELDS = {
    "missing_coordinates",
    "gps_jump",
    "duplicate",
    "late_or_out_of_order",
}


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise AirflowFailException(f"Required environment variable {name} is missing")
    return value


def _parse_utc(value: Any, field: str) -> datetime:
    if isinstance(value, str):
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            value = datetime.fromisoformat(normalized)
        except ValueError as error:
            raise AirflowFailException(f"{field} must be an ISO 8601 timestamp") from error
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise AirflowFailException(f"{field} must include a timezone")
    return value.astimezone(timezone.utc)


def _get_window(conf: Mapping[str, Any], context: Mapping[str, Any]) -> tuple[datetime, datetime]:
    has_start = "window_start" in conf
    has_end = "window_end" in conf
    if has_start != has_end:
        raise AirflowFailException("Provide both window_start and window_end in dag_run.conf")

    if has_start:
        start = _parse_utc(conf["window_start"], "window_start")
        end = _parse_utc(conf["window_end"], "window_end")
    else:
        start = _parse_utc(context["data_interval_start"], "data_interval_start")
        end = _parse_utc(context["data_interval_end"], "data_interval_end")

    if end <= start:
        raise AirflowFailException("The ETL window must have a positive duration")
    return start, end


def _load_manifest(
    collection: Any, window_start: datetime, window_end: datetime
) -> dict[str, Any]:
    collection.create_index(
        [("window_start", 1), ("window_end", 1)],
        unique=True,
        name="uq_data_quality_manifest_window",
    )
    manifest = collection.find_one(
        {"window_start": window_start, "window_end": window_end}
    )
    if manifest is None:
        raise AirflowFailException(
            "No data-quality manifest exists in MongoDB for "
            f"[{window_start.isoformat()}, {window_end.isoformat()})"
        )

    run_id = manifest.get("run_id")
    try:
        UUID(str(run_id))
    except (TypeError, ValueError, AttributeError) as error:
        raise AirflowFailException("Manifest run_id must be a UUID") from error

    counts = manifest.get("injected_counts")
    if not isinstance(counts, Mapping) or set(counts) != MANIFEST_FIELDS:
        raise AirflowFailException(
            "Manifest injected_counts must contain exactly: "
            + ", ".join(sorted(MANIFEST_FIELDS))
        )
    return manifest


def _process_batch(context: Mapping[str, Any]) -> dict[str, int]:
    conf = context["dag_run"].conf or {}
    window_start, window_end = _get_window(conf, context)

    mongo_client = MongoClient(_required_env("MONGO_URI"), serverSelectionTimeoutMS=5000)
    mysql_connection = None
    try:
        mongo_client.admin.command("ping")
        database = mongo_client[_required_env("MONGO_DATABASE")]
        manifest = _load_manifest(
            database[_required_env("MONGO_MANIFEST_COLLECTION")],
            window_start,
            window_end,
        )
        raw_collection = database[_required_env("MONGO_COLLECTION")]
        run_query = {
            "run_id": str(manifest["run_id"]),
            "scheduled_arrival_at": {"$gte": window_start, "$lt": window_end},
        }
        stop_visits = list(database["stop_visits"].find(run_query))
        alert_query = {
            "run_id": str(manifest["run_id"]),
            "event_timestamp": {"$gte": window_start, "$lt": window_end},
        }
        alerts = list(database["alerts"].find(alert_query))
        alert_ids = {alert["alert_id"] for alert in alerts}
        for visit in stop_visits:
            if visit.get("is_missed") and visit.get("visit_id"):
                alert_id = f"missed-stop:{visit['visit_id']}"
                if alert_id not in alert_ids:
                    alerts.append({
                        "alert_id": alert_id,
                        "alert_type": "missed_stop",
                        "run_id": str(manifest["run_id"]),
                        "bus_id": visit["bus_id"],
                        "route_id": visit["route_id"],
                        "terminal_id": visit["terminal_id"],
                        "event_timestamp": visit["event_timestamp"],
                        "source_message_id": visit.get("source_message_id"),
                        "details": {"visit_id": visit["visit_id"]},
                    })
        for document in (*stop_visits, *alerts):
            document.pop("_id", None)
        mysql_connection = connect_mysql_from_env()
        master_data = read_master_data(mysql_connection)
        with psycopg.connect(_required_env("POSTGRES_DSN")) as warehouse_connection:
            _, counts = run_telemetry_batch(
                raw_collection,
                warehouse_connection,
                master_data,
                manifest["run_id"],
                window_start,
                window_end,
                manifest["injected_counts"],
                stop_visits=stop_visits,
                alerts=alerts,
            )
        LOGGER.info("Loaded telemetry batch for [%s, %s): %s", window_start, window_end, counts)
        return counts
    finally:
        if mysql_connection is not None:
            mysql_connection.close()
        mongo_client.close()


@dag(
    dag_id="telemetry_batch_to_warehouse",
    description="Load manifested MongoDB telemetry windows through Pandas into PostgreSQL",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    tags=["pid-c-05", "storage", "etl"],
)
def telemetry_batch_to_warehouse():
    @task
    def process_batch() -> dict[str, int]:
        return _process_batch(get_current_context())

    process_batch()


telemetry_batch_to_warehouse()
