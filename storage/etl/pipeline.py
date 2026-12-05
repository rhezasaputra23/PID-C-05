from datetime import datetime, timezone
from typing import Any, Iterable, Mapping
from uuid import UUID

from storage.etl.telemetry import TelemetryETLResult, transform_telemetry
from storage.postgresql.loader import load_telemetry_batch


def run_telemetry_batch(
    raw_collection: Any,
    warehouse_connection: Any,
    master_data: Mapping[str, Any],
    run_id: UUID | str,
    source_window_start: datetime,
    source_window_end: datetime,
    injected_counts: Mapping[str, int],
    *,
    stop_visits: Iterable[Mapping[str, Any]] = (),
    alerts: Iterable[Mapping[str, Any]] = (),
) -> tuple[TelemetryETLResult, dict[str, int]]:
    """Extract one MongoDB time window, transform it, and load the warehouse."""
    window_start, window_end = _normalize_window(
        source_window_start, source_window_end
    )
    records = extract_telemetry_window(
        raw_collection, window_start, window_end, run_id=run_id
    )
    result = transform_telemetry(records, injected_counts)
    counts = load_telemetry_batch(
        warehouse_connection,
        result,
        master_data,
        run_id,
        window_start,
        window_end,
        stop_visits=stop_visits,
        alerts=alerts,
    )
    return result, counts


def extract_telemetry_window(
    raw_collection: Any,
    window_start: datetime,
    window_end: datetime,
    *,
    run_id: UUID | str | None = None,
) -> list[dict[str, Any]]:
    """Read one manifested run from the half-open UTC window [start, end)."""
    window_start, window_end = _normalize_window(window_start, window_end)
    query: dict[str, Any] = {
        "event_timestamp": {
            "$gte": window_start,
            "$lt": window_end,
        }
    }
    if run_id is not None:
        query["payload.run_id"] = str(run_id)
    cursor = raw_collection.find(query)
    try:
        cursor.sort([("event_timestamp", 1), ("_id", 1)])
        return list(cursor)
    finally:
        cursor.close()


def _normalize_window(
    window_start: datetime, window_end: datetime
) -> tuple[datetime, datetime]:
    start = _as_utc(window_start, "source_window_start")
    end = _as_utc(window_end, "source_window_end")
    if end < start:
        raise ValueError("source_window_end must not precede source_window_start")
    return start, end


def _as_utc(value: datetime, field: str) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise ValueError(f"{field} must include a timezone")
    return value.astimezone(timezone.utc)
