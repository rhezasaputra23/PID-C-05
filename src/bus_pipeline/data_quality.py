"""Telemetry data-quality validation, disposition, and shared constants."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime
from typing import Mapping


DIRTY_TYPES: tuple[str, ...] = (
    "missing_coordinates",
    "gps_jump",
    "duplicate",
    "late_out_of_order",
)

DISPOSITIONS: dict[str, str] = {
    "missing_coordinates": "quarantined_missing_coordinates",
    "gps_jump": "excluded_gps_jump",
    "duplicate": "deduplicated_drop",
    "late_out_of_order": "retained_raw_only_late",
}

MAX_IMPLIED_SPEED_KMH = 60.0
LATE_TOLERANCE_SECONDS = 120


@dataclass(frozen=True)
class BusQualityState:
    """Last accepted valid GPS reading for a single bus."""

    last_valid_time: datetime | None = None
    last_valid_lat: float | None = None
    last_valid_lon: float | None = None


@dataclass(frozen=True)
class ValidationResult:
    """Outcome of validating one telemetry message."""

    is_valid: bool
    dirty_type: str | None
    disposition: str
    reason: str | None
    next_state: BusQualityState


def _haversine_meters(
    first: tuple[float, float], second: tuple[float, float]
) -> float:
    latitude_delta = math.radians(second[0] - first[0])
    longitude_delta = math.radians(second[1] - first[1])
    first_latitude = math.radians(first[0])
    second_latitude = math.radians(second[0])
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(first_latitude)
        * math.cos(second_latitude)
        * math.sin(longitude_delta / 2) ** 2
    )
    haversine = max(0.0, min(1.0, haversine))
    return 2 * 6_371_000 * math.atan2(
        math.sqrt(haversine), math.sqrt(1 - haversine)
    )


def _parse_coordinate(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _parse_event_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed


def validate_telemetry_message(
    message: Mapping[str, object],
    state: BusQualityState,
    *,
    is_duplicate: bool = False,
    reference_time: datetime | None = None,
) -> ValidationResult:
    """Validate a telemetry message and return its explicit disposition."""
    if is_duplicate:
        return ValidationResult(
            is_valid=False,
            dirty_type="duplicate",
            disposition=DISPOSITIONS["duplicate"],
            reason="Duplicate message_id",
            next_state=state,
        )

    data = message.get("data")
    if not isinstance(data, Mapping):
        return ValidationResult(
            is_valid=False,
            dirty_type="missing_coordinates",
            disposition=DISPOSITIONS["missing_coordinates"],
            reason="Missing telemetry data payload",
            next_state=state,
        )

    latitude = _parse_coordinate(data.get("lat"))
    longitude = _parse_coordinate(data.get("lon"))
    if (
        latitude is None
        or longitude is None
        or not (-90.0 <= latitude <= 90.0 and -180.0 <= longitude <= 180.0)
        or (latitude == 0.0 and longitude == 0.0)
    ):
        return ValidationResult(
            is_valid=False,
            dirty_type="missing_coordinates",
            disposition=DISPOSITIONS["missing_coordinates"],
            reason="Missing, zero, or out-of-range coordinates",
            next_state=state,
        )

    event_time = _parse_event_time(message.get("timestamp"))
    if event_time is None:
        return ValidationResult(
            is_valid=False,
            dirty_type="late_out_of_order",
            disposition=DISPOSITIONS["late_out_of_order"],
            reason="Invalid or timezone-naive timestamp",
            next_state=state,
        )

    if (
        reference_time is not None
        and (reference_time - event_time).total_seconds() > LATE_TOLERANCE_SECONDS
    ) or (
        state.last_valid_time is not None and event_time <= state.last_valid_time
    ):
        return ValidationResult(
            is_valid=False,
            dirty_type="late_out_of_order",
            disposition=DISPOSITIONS["late_out_of_order"],
            reason="Message exceeds lateness tolerance or is out of order",
            next_state=state,
        )

    if (
        state.last_valid_time is not None
        and state.last_valid_lat is not None
        and state.last_valid_lon is not None
    ):
        elapsed_seconds = (event_time - state.last_valid_time).total_seconds()
        if elapsed_seconds > 0:
            distance_m = _haversine_meters(
                (state.last_valid_lat, state.last_valid_lon),
                (latitude, longitude),
            )
            implied_speed_kmh = (distance_m / elapsed_seconds) * 3.6
            if implied_speed_kmh > MAX_IMPLIED_SPEED_KMH:
                return ValidationResult(
                    is_valid=False,
                    dirty_type="gps_jump",
                    disposition=DISPOSITIONS["gps_jump"],
                    reason=(
                        f"Implied speed {implied_speed_kmh:.1f} km/h exceeds "
                        f"{MAX_IMPLIED_SPEED_KMH:.1f} km/h"
                    ),
                    next_state=state,
                )

    return ValidationResult(
        is_valid=True,
        dirty_type=None,
        disposition="accepted",
        reason=None,
        next_state=BusQualityState(
            last_valid_time=event_time,
            last_valid_lat=latitude,
            last_valid_lon=longitude,
        ),
    )
