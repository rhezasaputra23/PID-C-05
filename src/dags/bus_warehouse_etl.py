"""Airflow DAG orchestrating 7-day backfill check, Pandas ETL, and warehouse verification."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

_BASE_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = _BASE_DIR / "src" if (_BASE_DIR / "src").is_dir() else _BASE_DIR
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


def task_ensure_warehouse_schema() -> None:
    import psycopg
    from bus_pipeline.warehouse import ensure_warehouse_schema

    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=10,
    ) as connection:
        ensure_warehouse_schema(connection)


def task_ensure_backfill_data() -> dict[str, object]:
    from pymongo import MongoClient
    from bus_pipeline.backfill import (
        DEFAULT_BACKFILL_DAYS,
        DEFAULT_DIRTY_RATE,
        DEFAULT_DIRTY_SEED,
        DEFAULT_INTERVAL_SECONDS,
        DEFAULT_TRAFFIC_SEED,
        BackfillConfig,
        persist_backfill_to_mongo,
    )
    from bus_pipeline.signature import load_signature_catalog

    run_tag = os.getenv("BACKFILL_RUN_TAG", "7d-backfill")
    force = os.getenv("FORCE_BACKFILL", "false").lower() == "true"

    if not force:
        client = MongoClient(
            host=os.getenv("MONGO_HOST", "mongo"),
            port=int(os.getenv("MONGO_PORT", "27017")),
            username=os.getenv("MONGO_INITDB_ROOT_USERNAME", "pid"),
            password=os.getenv("MONGO_INITDB_ROOT_PASSWORD", "change-me"),
            authSource="admin",
            serverSelectionTimeoutMS=10_000,
        )
        try:
            db = client[os.getenv("MONGO_DATABASE", "pid")]
            existing = db["backfill_runs"].find_one({"_id": run_tag})
            if existing is not None:
                return {
                    "status": "skipped_existing",
                    "run_tag": run_tag,
                    "total_messages": int(existing.get("total_messages", 0)),
                }
        finally:
            client.close()

    end_time_raw = os.getenv("BACKFILL_END_TIME")
    end_time = (
        datetime.fromisoformat(end_time_raw.replace("Z", "+00:00"))
        if end_time_raw
        else datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc)
    )
    config = BackfillConfig(
        days=int(os.getenv("BACKFILL_DAYS", str(DEFAULT_BACKFILL_DAYS))),
        interval_seconds=int(
            os.getenv("BACKFILL_INTERVAL_SECONDS", str(DEFAULT_INTERVAL_SECONDS))
        ),
        dirty_rate=float(os.getenv("DIRTY_RATE", str(DEFAULT_DIRTY_RATE))),
        dirty_seed=int(os.getenv("DIRTY_SEED", str(DEFAULT_DIRTY_SEED))),
        traffic_seed=int(os.getenv("TRAFFIC_SEED", str(DEFAULT_TRAFFIC_SEED))),
        end_time=end_time,
        run_tag=run_tag,
    )
    catalog = load_signature_catalog()
    summary = persist_backfill_to_mongo(catalog, config)
    return {
        "status": "backfilled",
        "run_tag": summary.run_tag,
        "total_messages": summary.total_messages,
        "injected_counts": summary.injected_counts,
    }


def task_run_pandas_etl(**context: object) -> dict[str, object]:
    from bus_pipeline.etl import run_etl_pipeline

    dag_run = context.get("dag_run") if isinstance(context, dict) else None
    run_id = getattr(dag_run, "run_id", None)
    return run_etl_pipeline(run_id=str(run_id) if run_id else None)


def task_verify_warehouse_idempotency() -> dict[str, object]:
    import psycopg
    from bus_pipeline.warehouse import query_batch_data_quality, query_route_performance

    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM dim_route")
            route_count = int(cursor.fetchone()[0])
            cursor.execute("SELECT COUNT(*) FROM dim_bus")
            bus_count = int(cursor.fetchone()[0])
            cursor.execute("SELECT COUNT(*) FROM dim_stop")
            stop_count = int(cursor.fetchone()[0])
            cursor.execute("SELECT COUNT(*) FROM fact_stop_event")
            fact_count = int(cursor.fetchone()[0])
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM (
                    SELECT event_natural_key
                    FROM fact_stop_event
                    GROUP BY event_natural_key
                    HAVING COUNT(*) > 1
                ) dup
                """
            )
            duplicate_fact_keys = int(cursor.fetchone()[0])

        if route_count != 2 or bus_count != 20 or stop_count != 11:
            raise RuntimeError(
                f"Unexpected dimension counts: routes={route_count}, buses={bus_count}, stops={stop_count}"
            )
        if fact_count <= 0:
            raise RuntimeError("fact_stop_event is empty after ETL")
        if duplicate_fact_keys != 0:
            raise RuntimeError(f"Duplicate natural keys found: {duplicate_fact_keys}")

        route_perf = query_route_performance(connection, days=7)
        dq_report = query_batch_data_quality(connection)
        if len(route_perf["routes"]) != 2:
            raise RuntimeError("Expected 7-day performance metrics for both routes")
        if len(dq_report) != 4:
            raise RuntimeError("Expected batch DQ report for all 4 dirty types")

    return {
        "route_count": route_count,
        "bus_count": bus_count,
        "stop_count": stop_count,
        "fact_count": fact_count,
        "best_route": route_perf["best_route"],
        "worst_route": route_perf["worst_route"],
    }


default_args = {
    "owner": "pid-c05",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pid_c05_bus_warehouse_etl",
    default_args=default_args,
    description="Daily Pandas ETL and batch data quality load into PostgreSQL star schema",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["pid-c05", "etl", "warehouse", "data-quality"],
) as dag:
    ensure_schema_task = PythonOperator(
        task_id="ensure_warehouse_schema",
        python_callable=task_ensure_warehouse_schema,
    )
    ensure_backfill_task = PythonOperator(
        task_id="ensure_backfill_data",
        python_callable=task_ensure_backfill_data,
    )
    run_etl_task = PythonOperator(
        task_id="run_pandas_etl",
        python_callable=task_run_pandas_etl,
    )
    verify_task = PythonOperator(
        task_id="verify_warehouse_idempotency",
        python_callable=task_verify_warehouse_idempotency,
    )

    ensure_schema_task >> ensure_backfill_task >> run_etl_task >> verify_task
