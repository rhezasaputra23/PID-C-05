"""Streaming KPI calculations for 1-minute and 15-minute windows."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Iterable


MOVING_SPEED_THRESHOLD_KMH = 1.0
KPI_WINDOWS_MINUTES: tuple[int, ...] = (1, 15)


@dataclass(frozen=True)
class TelemetrySample:
    """Valid telemetry speed reading used for windowed KPI aggregation."""

    bus_id: str
    route_id: str
    event_time: datetime
    speed_kmh: float


@dataclass(frozen=True)
class WindowKpi:
    """Aggregated fleet speed and moving/stopped bus counts for one window."""

    window_minutes: int
    window_start: datetime
    window_end: datetime
    avg_speed_kmh: float
    moving_buses: int
    stopped_buses: int
    sample_count: int


def compute_window_kpi(
    samples: Iterable[TelemetrySample],
    reference_time: datetime,
    window_minutes: int,
) -> WindowKpi:
    """Compute average speed and moving/stopped bus counts over a trailing window."""
    if window_minutes <= 0:
        raise ValueError("window_minutes must be positive")

    window_start = reference_time - timedelta(minutes=window_minutes)
    in_window = [
        sample
        for sample in samples
        if window_start < sample.event_time <= reference_time
    ]
    if not in_window:
        return WindowKpi(
            window_minutes=window_minutes,
            window_start=window_start,
            window_end=reference_time,
            avg_speed_kmh=0.0,
            moving_buses=0,
            stopped_buses=0,
            sample_count=0,
        )

    latest_by_bus: dict[str, TelemetrySample] = {}
    speed_sum = 0.0
    for sample in in_window:
        speed_sum += sample.speed_kmh
        existing = latest_by_bus.get(sample.bus_id)
        if existing is None or sample.event_time >= existing.event_time:
            latest_by_bus[sample.bus_id] = sample

    moving_buses = sum(
        1
        for sample in latest_by_bus.values()
        if sample.speed_kmh > MOVING_SPEED_THRESHOLD_KMH
    )
    stopped_buses = len(latest_by_bus) - moving_buses
    return WindowKpi(
        window_minutes=window_minutes,
        window_start=window_start,
        window_end=reference_time,
        avg_speed_kmh=round(speed_sum / len(in_window), 2),
        moving_buses=moving_buses,
        stopped_buses=stopped_buses,
        sample_count=len(in_window),
    )
