import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

import pandas as pd


DIRTY_TYPES = {
    "missing_coordinates": "is_missing_coordinates",
    "gps_jump": "is_gps_jump",
    "duplicate": "is_duplicate",
    "late_or_out_of_order": "is_late_or_out_of_order",
}

OUTPUT_COLUMNS = [
    "message_id",
    "bus_id",
    "route_id",
    "event_timestamp",
    "received_at",
    "lat",
    "lon",
    "speed_kmh",
    "heading",
    "passengers_in",
    "passengers_out",
    "occupancy",
    "is_missing_coordinates",
    "is_duplicate",
    "is_gps_jump",
    "is_out_of_order",
    "is_late",
    "is_late_or_out_of_order",
    "is_historical_eligible",
    "is_realtime_eligible",
    "is_current_position_candidate",
]


@dataclass(frozen=True)
class TelemetryETLResult:
    telemetry: pd.DataFrame
    quality_counts: pd.DataFrame


def transform_telemetry(
    records: Iterable[Mapping[str, Any]],
    injected_counts: Mapping[str, int],
    *,
    gps_jump_threshold_kmh: float = 60.0,
    lateness_threshold_seconds: int = 120,
) -> TelemetryETLResult:
    """Normalize MongoDB raw documents and report explicit data-quality outcomes."""
    _validate_injected_counts(injected_counts)
    if not math.isfinite(gps_jump_threshold_kmh) or gps_jump_threshold_kmh <= 0:
        raise ValueError("gps_jump_threshold_kmh must be a positive finite number")
    if (
        isinstance(lateness_threshold_seconds, bool)
        or not isinstance(lateness_threshold_seconds, int)
        or lateness_threshold_seconds < 0
    ):
        raise ValueError("lateness_threshold_seconds must be a nonnegative integer")

    rows = [_normalize_record(record, index) for index, record in enumerate(records)]
    frame = pd.DataFrame.from_records(rows)
    if frame.empty:
        frame = pd.DataFrame(columns=OUTPUT_COLUMNS + ["_source_order"])
    else:
        frame.sort_values(
            ["received_at", "_source_order"], kind="mergesort", inplace=True
        )
        frame.reset_index(drop=True, inplace=True)
        _classify_quality(frame, gps_jump_threshold_kmh, lateness_threshold_seconds)

    quality_rows = []
    for dirty_type, flag in DIRTY_TYPES.items():
        detected_count = int(frame[flag].sum()) if not frame.empty else 0
        quality_rows.append(
            {
                "dirty_type": dirty_type,
                "injected_count": injected_counts[dirty_type],
                "detected_count": detected_count,
                "handled_count": detected_count,
            }
        )

    return TelemetryETLResult(
        telemetry=frame.drop(columns=["_source_order"], errors="ignore"),
        quality_counts=pd.DataFrame.from_records(
            quality_rows,
            columns=["dirty_type", "injected_count", "detected_count", "handled_count"],
        ),
    )


def _validate_injected_counts(counts: Mapping[str, int]) -> None:
    missing = set(DIRTY_TYPES) - set(counts)
    unexpected = set(counts) - set(DIRTY_TYPES)
    if missing or unexpected:
        raise ValueError(
            "injected_counts must include exactly these dirty types: "
            + ", ".join(DIRTY_TYPES)
        )
    for dirty_type, count in counts.items():
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError(
                f"Injected count for {dirty_type} must be a nonnegative integer"
            )


def _normalize_record(record: Mapping[str, Any], source_order: int) -> dict[str, Any]:
    if not isinstance(record, Mapping):
        raise ValueError("Each raw telemetry record must be a mapping")

    payload = record.get("payload")
    if not isinstance(payload, Mapping):
        raise ValueError("Raw telemetry record must contain a payload mapping")
    data = payload.get("data", payload)
    if not isinstance(data, Mapping):
        raise ValueError("Telemetry payload data must be a mapping")

    message_id = record.get("message_id")
    bus_id = record.get("bus_id")
    if not isinstance(message_id, str) or not message_id.strip():
        raise ValueError("Raw telemetry record must have a non-empty message_id")
    if not isinstance(bus_id, str) or not bus_id.strip():
        raise ValueError("Raw telemetry record must have a non-empty bus_id")

    return {
        "message_id": message_id,
        "bus_id": bus_id,
        "route_id": payload.get("route_id"),
        "event_timestamp": _as_utc_datetime(
            record.get("event_timestamp"), "event_timestamp"
        ),
        "received_at": _as_utc_datetime(record.get("received_at"), "received_at"),
        "lat": _number(data.get("lat")),
        "lon": _number(data.get("lon")),
        "speed_kmh": _number(data.get("speed_kmh")),
        "heading": _number(data.get("heading")),
        "passengers_in": _number(data.get("passengers_in")),
        "passengers_out": _number(data.get("passengers_out")),
        "occupancy": _number(data.get("occupancy")),
        "_source_order": source_order,
    }


def _classify_quality(
    frame: pd.DataFrame,
    gps_jump_threshold_kmh: float,
    lateness_threshold_seconds: int,
) -> None:
    missing_coordinates = []
    duplicate = frame["message_id"].duplicated(keep="first")
    out_of_order = []
    late = []
    gps_jump = [False] * len(frame)
    latest_event_by_bus: dict[str, datetime] = {}
    previous_valid_position: dict[str, tuple[float, float, datetime]] = {}

    for index, row in enumerate(frame.itertuples(index=False)):
        latitude = row.lat
        longitude = row.lon
        coordinates_valid = (
            latitude is not None
            and longitude is not None
            and -90 <= latitude <= 90
            and -180 <= longitude <= 180
            and not (latitude == 0 and longitude == 0)
        )
        missing_coordinates.append(not coordinates_valid)

        latest_event = latest_event_by_bus.get(row.bus_id)
        is_out_of_order = latest_event is not None and row.event_timestamp < latest_event
        late_by_seconds = (
            (latest_event - row.event_timestamp).total_seconds()
            if is_out_of_order
            else 0
        )
        is_late = late_by_seconds > lateness_threshold_seconds
        out_of_order.append(is_out_of_order)
        late.append(is_late)

        if latest_event is None or row.event_timestamp > latest_event:
            latest_event_by_bus[row.bus_id] = row.event_timestamp

        if bool(duplicate.iloc[index]) or not coordinates_valid or is_out_of_order:
            continue

        previous = previous_valid_position.get(row.bus_id)
        if previous is not None:
            previous_lat, previous_lon, previous_timestamp = previous
            elapsed_seconds = (row.event_timestamp - previous_timestamp).total_seconds()
            if elapsed_seconds > 0:
                speed_kmh = (
                    _haversine_m(previous_lat, previous_lon, latitude, longitude)
                    / elapsed_seconds
                    * 3.6
                )
                if speed_kmh > gps_jump_threshold_kmh:
                    gps_jump[index] = True
                    continue

        previous_valid_position[row.bus_id] = (
            latitude,
            longitude,
            row.event_timestamp,
        )

    frame["is_missing_coordinates"] = missing_coordinates
    frame["is_duplicate"] = duplicate.to_list()
    frame["is_gps_jump"] = gps_jump
    frame["is_out_of_order"] = out_of_order
    frame["is_late"] = late
    frame["is_late_or_out_of_order"] = [
        is_late or is_out_of_order
        for is_late, is_out_of_order in zip(late, out_of_order)
    ]
    frame["is_historical_eligible"] = ~frame["is_duplicate"]
    frame["is_realtime_eligible"] = (
        ~frame["is_duplicate"]
        & ~frame["is_missing_coordinates"]
        & ~frame["is_gps_jump"]
        & ~frame["is_late"]
    )
    frame["is_current_position_candidate"] = (
        frame["is_realtime_eligible"] & ~frame["is_out_of_order"]
    )


def _as_utc_datetime(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError as error:
            raise ValueError(f"{field} must be an ISO 8601 timestamp") from error
    else:
        raise ValueError(f"{field} must be a datetime or ISO 8601 timestamp")

    # BSON dates are UTC; PyMongo returns them as naive datetimes by default.
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius_m = 6_371_000
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    delta_lat = math.radians(lat2 - lat1)
    delta_lon = math.radians(lon2 - lon1)
    haversine = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat1_rad)
        * math.cos(lat2_rad)
        * math.sin(delta_lon / 2) ** 2
    )
    haversine = min(1.0, max(0.0, haversine))
    return 2 * radius_m * math.atan2(
        math.sqrt(haversine), math.sqrt(1 - haversine)
    )
