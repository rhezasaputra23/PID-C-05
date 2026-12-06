"""Batch Pandas ETL and data-quality reporting from MongoDB telemetry to PostgreSQL star schema."""

from __future__ import annotations

import json
import os
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

import pandas as pd

from .data_quality import (
    DIRTY_TYPES,
    DISPOSITIONS,
    BusQualityState,
    validate_telemetry_message,
)
from .signature import (
    SignatureCatalog,
    SignatureState,
    detect_missed_stops,
    evaluate_position,
    load_signature_catalog,
)
from .warehouse import (
    FactStopEventRecord,
    ensure_warehouse_schema,
    load_mysql_dimension_master,
    upsert_batch_data_quality_report,
    upsert_dimensions,
    upsert_fact_stop_events,
)


@dataclass(frozen=True)
class EtlTransformResult:
    """Outputs of the Pandas validation and signature-fact transformation."""

    facts: list[FactStopEventRecord]
    timestamps: list[datetime]
    raw_record_count: int
    valid_record_count: int
    detected_counts: dict[str, int]
    handled_counts: dict[str, int]
    injected_counts: dict[str, int]
    dq_dataframe: pd.DataFrame
    window_start: datetime | None
    window_end: datetime | None


def _normalize_to_dataframe(raw_documents: Iterable[Mapping[str, object]]) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for order_idx, doc in enumerate(raw_documents):
        data = doc.get("data")
        data_map = data if isinstance(data, Mapping) else {}
        ingest_seq = doc.get("ingest_seq")
        is_backfill = doc.get("source") == "backfill" and isinstance(ingest_seq, (int, float))
        rows.append(
            {
                "order_idx": order_idx,
                "source_priority": 0 if is_backfill else 1,
                "ingest_seq": int(ingest_seq) if is_backfill else order_idx,
                "message_id": str(doc.get("message_id", "")),
                "vehicle_id": str(doc.get("vehicle_id", "")),
                "route_id": str(doc.get("route_id", "")),
                "timestamp": doc.get("timestamp"),
                "lat": data_map.get("lat"),
                "lon": data_map.get("lon"),
                "speed_kmh": data_map.get("speed_kmh", 0.0),
                "heading": data_map.get("heading", 0.0),
                "passengers_in": data_map.get("passengers_in", 0),
                "passengers_out": data_map.get("passengers_out", 0),
                "occupancy": data_map.get("occupancy", 0),
                "has_data_dict": isinstance(data, Mapping),
            }
        )
    if not rows:
        return pd.DataFrame(
            columns=[
                "order_idx",
                "source_priority",
                "ingest_seq",
                "message_id",
                "vehicle_id",
                "route_id",
                "timestamp",
                "lat",
                "lon",
                "speed_kmh",
                "heading",
                "passengers_in",
                "passengers_out",
                "occupancy",
                "has_data_dict",
            ]
        )
    df = pd.DataFrame(rows)
    return df.sort_values(
        ["source_priority", "ingest_seq", "order_idx"], kind="mergesort"
    ).reset_index(drop=True)


def run_pandas_etl_transform(
    raw_documents: Iterable[Mapping[str, object]],
    catalog: SignatureCatalog,
    route_names: Mapping[str, str],
    *,
    injected_counts: Mapping[str, int] | None = None,
) -> EtlTransformResult:
    """Validate raw telemetry with Pandas, summarize batch DQ, and derive stop facts."""
    df = _normalize_to_dataframe(raw_documents)
    raw_count = len(df)
    detected_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
    handled_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
    effective_injected = {
        dirty_type: int((injected_counts or {}).get(dirty_type, 0))
        for dirty_type in DIRTY_TYPES
    }

    if raw_count == 0:
        dq_df = pd.DataFrame(
            [
                {
                    "dirty_type": dirty_type,
                    "disposition": DISPOSITIONS[dirty_type],
                    "injected_count": effective_injected[dirty_type],
                    "detected_count": 0,
                    "handled_count": 0,
                }
                for dirty_type in DIRTY_TYPES
            ]
        )
        return EtlTransformResult(
            facts=[],
            timestamps=[],
            raw_record_count=0,
            valid_record_count=0,
            detected_counts=detected_counts,
            handled_counts=handled_counts,
            injected_counts=effective_injected,
            dq_dataframe=dq_df,
            window_start=None,
            window_end=None,
        )

    seen_message_ids: set[str] = set()
    quality_state_by_bus: dict[str, BusQualityState] = defaultdict(BusQualityState)

    is_valid_col: list[bool] = []
    dirty_type_col: list[str | None] = []
    disposition_col: list[str] = []
    parsed_time_col: list[datetime | None] = []

    for row in df.itertuples(index=False):
        message_id = row.message_id
        bus_id = row.vehicle_id
        is_duplicate = bool(message_id) and message_id in seen_message_ids
        if message_id:
            seen_message_ids.add(message_id)

        state = quality_state_by_bus[bus_id]
        msg_payload: dict[str, object] = {
            "message_id": message_id,
            "vehicle_id": bus_id,
            "route_id": row.route_id,
            "timestamp": row.timestamp,
            "data": (
                {"lat": row.lat, "lon": row.lon}
                if row.has_data_dict
                else None
            ),
        }
        result = validate_telemetry_message(
            msg_payload,
            state,
            is_duplicate=is_duplicate,
            reference_time=None,
        )
        quality_state_by_bus[bus_id] = result.next_state
        is_valid_col.append(result.is_valid)
        dirty_type_col.append(result.dirty_type)
        disposition_col.append(result.disposition)
        parsed_time_col.append(
            result.next_state.last_valid_time if result.is_valid else None
        )
        if not result.is_valid and result.dirty_type is not None:
            detected_counts[result.dirty_type] += 1
            handled_counts[result.dirty_type] += 1

    df["is_valid"] = is_valid_col
    df["dirty_type"] = dirty_type_col
    df["disposition"] = disposition_col
    df["event_time"] = parsed_time_col

    valid_df = df[df["is_valid"]].copy()
    valid_count = len(valid_df)
    if valid_count > 0:
        for numeric_col, low, high in (
            ("passengers_in", 0, 40),
            ("passengers_out", 0, 40),
            ("occupancy", 0, 40),
        ):
            valid_df[numeric_col] = (
                pd.to_numeric(valid_df[numeric_col], errors="coerce")
                .fillna(0)
                .astype(int)
                .clip(lower=low, upper=high)
            )
        valid_df["speed_kmh"] = (
            pd.to_numeric(valid_df["speed_kmh"], errors="coerce")
            .fillna(0.0)
            .astype(float)
            .clip(lower=0.0, upper=60.0)
        )
        valid_df = valid_df.sort_values(
            ["vehicle_id", "event_time", "ingest_seq"], kind="mergesort"
        )

    sig_state_by_bus: dict[str, SignatureState] = defaultdict(SignatureState)
    recorded_keys_by_bus: dict[str, set[tuple[str, datetime]]] = defaultdict(set)
    facts_by_key: dict[tuple[str, str, str, datetime], FactStopEventRecord] = {}
    open_arrival_by_bus_stop: dict[tuple[str, str], tuple[str, str, str, datetime]] = {}
    timestamps: list[datetime] = []

    for row in valid_df.itertuples(index=False):
        bus_id = str(row.vehicle_id)
        route_id = str(row.route_id)
        event_time: datetime = row.event_time
        sig_payload: dict[str, object] = {
            "message_id": row.message_id,
            "vehicle_id": bus_id,
            "route_id": route_id,
            "timestamp": row.timestamp,
            "data": {"lat": row.lat, "lon": row.lon},
        }
        sig_result = evaluate_position(
            sig_payload, catalog, sig_state_by_bus[bus_id]
        )
        sig_state_by_bus[bus_id] = sig_result.state

        for event in sig_result.events:
            if event.event_type == "arrival" and event.scheduled_time is not None:
                visit_key = (bus_id, route_id, event.stop_id, event.scheduled_time)
                recorded_keys_by_bus[bus_id].add((event.stop_id, event.scheduled_time))
                delay_s = int(event.delay_seconds or 0)
                if delay_s > 600:
                    status = "missed"
                    observed_time = None
                elif delay_s > 300:
                    status = "late"
                    observed_time = event.event_time
                else:
                    status = "on_time"
                    observed_time = event.event_time

                existing = facts_by_key.get(visit_key)
                if existing is None or existing.status != "missed":
                    facts_by_key[visit_key] = FactStopEventRecord(
                        bus_id=bus_id,
                        route_id=route_id,
                        route_name=route_names.get(route_id, route_id),
                        stop_id=event.stop_id,
                        scheduled_time=event.scheduled_time,
                        observed_time=observed_time,
                        departure_time=None,
                        status=status,
                        delay_seconds=delay_s,
                        passengers_in=int(row.passengers_in),
                        passengers_out=int(row.passengers_out),
                        occupancy=int(row.occupancy),
                    )
                    open_arrival_by_bus_stop[(bus_id, event.stop_id)] = visit_key
                    timestamps.append(event.scheduled_time)

            elif event.event_type == "departure":
                open_key = open_arrival_by_bus_stop.pop((bus_id, event.stop_id), None)
                if open_key is not None and open_key in facts_by_key:
                    prev = facts_by_key[open_key]
                    if prev.observed_time is not None:
                        facts_by_key[open_key] = FactStopEventRecord(
                            bus_id=prev.bus_id,
                            route_id=prev.route_id,
                            route_name=prev.route_name,
                            stop_id=prev.stop_id,
                            scheduled_time=prev.scheduled_time,
                            observed_time=prev.observed_time,
                            departure_time=event.event_time,
                            status=prev.status,
                            delay_seconds=prev.delay_seconds,
                            passengers_in=prev.passengers_in,
                            passengers_out=prev.passengers_out,
                            occupancy=prev.occupancy,
                        )

        missed_events, _ = detect_missed_stops(
            message_id=str(row.message_id),
            bus_id=bus_id,
            route_id=route_id,
            event_time=event_time,
            catalog=catalog,
            recorded_stop_keys=recorded_keys_by_bus[bus_id],
        )
        for missed in missed_events:
            if missed.scheduled_time is None:
                continue
            recorded_keys_by_bus[bus_id].add((missed.stop_id, missed.scheduled_time))
            visit_key = (bus_id, route_id, missed.stop_id, missed.scheduled_time)
            facts_by_key[visit_key] = FactStopEventRecord(
                bus_id=bus_id,
                route_id=route_id,
                route_name=route_names.get(route_id, route_id),
                stop_id=missed.stop_id,
                scheduled_time=missed.scheduled_time,
                observed_time=None,
                departure_time=None,
                status="missed",
                delay_seconds=int(missed.delay_seconds or 601),
                passengers_in=0,
                passengers_out=0,
                occupancy=int(row.occupancy),
            )
            timestamps.append(missed.scheduled_time)

    dq_rows = [
        {
            "dirty_type": dirty_type,
            "disposition": DISPOSITIONS[dirty_type],
            "injected_count": effective_injected[dirty_type],
            "detected_count": detected_counts[dirty_type],
            "handled_count": handled_counts[dirty_type],
        }
        for dirty_type in DIRTY_TYPES
    ]
    dq_df = pd.DataFrame(dq_rows)

    facts = sorted(
        facts_by_key.values(),
        key=lambda item: (item.scheduled_time, item.route_id, item.bus_id, item.stop_id),
    )
    window_start = min(timestamps) if timestamps else None
    window_end = max(timestamps) if timestamps else None
    return EtlTransformResult(
        facts=facts,
        timestamps=timestamps,
        raw_record_count=raw_count,
        valid_record_count=valid_count,
        detected_counts=detected_counts,
        handled_counts=handled_counts,
        injected_counts=effective_injected,
        dq_dataframe=dq_df,
        window_start=window_start,
        window_end=window_end,
    )


def run_etl_pipeline(*, run_id: str | None = None) -> dict[str, object]:
    """Extract raw telemetry from MongoDB, validate/transform via Pandas, and load Postgres warehouse."""
    import psycopg
    from psycopg.types.json import Jsonb
    from pymongo import MongoClient

    effective_run_id = run_id or f"etl-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    started_at = datetime.now(timezone.utc)

    catalog = load_signature_catalog()
    master_rows = load_mysql_dimension_master()
    route_names = {
        str(row["route_id"]): str(row["route_name"])
        for row in master_rows["routes"]
    }

    mongo = MongoClient(
        host=os.getenv("MONGO_HOST", "localhost"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.getenv("MONGO_INITDB_ROOT_USERNAME", "pid"),
        password=os.getenv("MONGO_INITDB_ROOT_PASSWORD", "change-me"),
        authSource="admin",
        serverSelectionTimeoutMS=10_000,
    )
    try:
        db = mongo[os.getenv("MONGO_DATABASE", "pid")]
        telemetry_col = db[os.getenv("MONGO_COLLECTION", "telemetry")]
        injected_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
        has_backfill_runs = False
        for run_doc in db["backfill_runs"].find({}):
            has_backfill_runs = True
            counts = run_doc.get("injected_counts") or {}
            for dirty_type in DIRTY_TYPES:
                injected_counts[dirty_type] += int(counts.get(dirty_type, 0))
        include_live = os.getenv("ETL_INCLUDE_LIVE", "false").lower() == "true"
        mongo_filter: dict[str, object] = (
            {"source": "backfill"}
            if has_backfill_runs and not include_live
            else {}
        )
        projection = {
            "ingest_seq": 1,
            "source": 1,
            "message_id": 1,
            "vehicle_id": 1,
            "route_id": 1,
            "timestamp": 1,
            "data": 1,
        }
        telemetry_col.create_index("vehicle_id")
        known_buses = sorted(catalog.schedules.keys())
        all_facts: list[FactStopEventRecord] = []
        all_timestamps: list[datetime] = []
        raw_record_count = 0
        valid_record_count = 0
        detected_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
        handled_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}

        partition_filters: list[dict[str, object]] = [
            {**mongo_filter, "vehicle_id": bus_id} for bus_id in known_buses
        ]
        partition_filters.append({**mongo_filter, "vehicle_id": {"$nin": known_buses}})

        for part_filter in partition_filters:
            part_result = run_pandas_etl_transform(
                telemetry_col.find(part_filter, projection),
                catalog,
                route_names,
            )
            raw_record_count += part_result.raw_record_count
            valid_record_count += part_result.valid_record_count
            all_facts.extend(part_result.facts)
            all_timestamps.extend(part_result.timestamps)
            for dirty_type in DIRTY_TYPES:
                detected_counts[dirty_type] += part_result.detected_counts[dirty_type]
                handled_counts[dirty_type] += part_result.handled_counts[dirty_type]

        all_facts.sort(
            key=lambda item: (
                item.scheduled_time,
                item.route_id,
                item.bus_id,
                item.stop_id,
            )
        )
        dq_df = pd.DataFrame(
            [
                {
                    "dirty_type": dirty_type,
                    "disposition": DISPOSITIONS[dirty_type],
                    "injected_count": injected_counts[dirty_type],
                    "detected_count": detected_counts[dirty_type],
                    "handled_count": handled_counts[dirty_type],
                }
                for dirty_type in DIRTY_TYPES
            ]
        )
        transform = EtlTransformResult(
            facts=all_facts,
            timestamps=all_timestamps,
            raw_record_count=raw_record_count,
            valid_record_count=valid_record_count,
            detected_counts=detected_counts,
            handled_counts=handled_counts,
            injected_counts=injected_counts,
            dq_dataframe=dq_df,
            window_start=min(all_timestamps) if all_timestamps else None,
            window_end=max(all_timestamps) if all_timestamps else None,
        )
    finally:
        mongo.close()

    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=10,
    ) as connection:
        ensure_warehouse_schema(connection)
        key_maps = upsert_dimensions(
            connection,
            master_rows,
            transform.timestamps,
        )
        fact_rows_upserted = upsert_fact_stop_events(
            connection,
            transform.facts,
            key_maps,
        )
        upsert_batch_data_quality_report(
            connection,
            effective_run_id,
            transform.injected_counts,
            transform.detected_counts,
            transform.handled_counts,
        )
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO etl_batch_runs (
                    run_id, started_at, finished_at, status,
                    raw_record_count, valid_record_count, fact_rows_upserted,
                    window_start, window_end, details
                ) VALUES (%s, %s, NOW(), 'success', %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id) DO UPDATE SET
                    finished_at = NOW(),
                    status = 'success',
                    raw_record_count = EXCLUDED.raw_record_count,
                    valid_record_count = EXCLUDED.valid_record_count,
                    fact_rows_upserted = EXCLUDED.fact_rows_upserted,
                    window_start = EXCLUDED.window_start,
                    window_end = EXCLUDED.window_end,
                    details = EXCLUDED.details
                """,
                (
                    effective_run_id,
                    started_at,
                    transform.raw_record_count,
                    transform.valid_record_count,
                    fact_rows_upserted,
                    transform.window_start,
                    transform.window_end,
                    Jsonb(
                        {
                            "injected_counts": transform.injected_counts,
                            "detected_counts": transform.detected_counts,
                            "handled_counts": transform.handled_counts,
                        }
                    ),
                ),
            )
        connection.commit()

    return {
        "run_id": effective_run_id,
        "raw_record_count": transform.raw_record_count,
        "valid_record_count": transform.valid_record_count,
        "fact_rows_upserted": fact_rows_upserted,
        "injected_counts": transform.injected_counts,
        "detected_counts": transform.detected_counts,
        "handled_counts": transform.handled_counts,
        "window_start": transform.window_start.isoformat() if transform.window_start else None,
        "window_end": transform.window_end.isoformat() if transform.window_end else None,
    }


def main() -> None:
    summary = run_etl_pipeline(run_id=os.getenv("ETL_RUN_ID"))
    print(json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
