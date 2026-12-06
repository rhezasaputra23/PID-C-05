"""PostgreSQL star-schema warehouse DDL, idempotent upserts, and historical queries."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, TypedDict

from .data_quality import DIRTY_TYPES, DISPOSITIONS
from .signature import MALANG_TIMEZONE


class TimeDimensionRow(TypedDict):
    """Typed row for dim_time."""

    time_key: int
    full_date: date
    year: int
    month: int
    day: int
    hour: int
    day_of_week: int
    day_name: str
    is_weekend: bool
    is_peak_hour: bool


DAY_NAMES: tuple[str, ...] = (
    "Senin",
    "Selasa",
    "Rabu",
    "Kamis",
    "Jumat",
    "Sabtu",
    "Minggu",
)


@dataclass(frozen=True)
class FactStopEventRecord:
    """Normalized scheduled/observed stop-visit fact row."""

    bus_id: str
    route_id: str
    route_name: str
    stop_id: str
    scheduled_time: datetime
    observed_time: datetime | None
    departure_time: datetime | None
    status: str  # 'on_time' | 'late' | 'missed'
    delay_seconds: int
    passengers_in: int
    passengers_out: int
    occupancy: int
    source: str = "batch_etl"

    @property
    def event_natural_key(self) -> str:
        scheduled_utc = self.scheduled_time.astimezone(timezone.utc).isoformat()
        return f"{self.bus_id}|{self.route_id}|{self.stop_id}|{scheduled_utc}"

    @property
    def is_observed(self) -> bool:
        return self.status in ("on_time", "late")

    @property
    def is_on_time(self) -> bool:
        return self.status == "on_time"

    @property
    def is_late(self) -> bool:
        return self.status == "late"

    @property
    def is_missed(self) -> bool:
        return self.status == "missed"


def read_warehouse_schema() -> str:
    resolved = Path(__file__).resolve()
    for parent in (resolved.parents[1], resolved.parents[2]):
        candidate = parent / "database" / "warehouse.sql"
        if candidate.exists():
            return candidate.read_text(encoding="utf-8")
    raise FileNotFoundError("Could not locate database/warehouse.sql")


def ensure_warehouse_schema(connection: Any) -> None:
    with connection.cursor() as cursor:
        for statement in read_warehouse_schema().split(";"):
            if statement.strip():
                cursor.execute(statement)
    connection.commit()


def build_time_dimension_row(timestamp: datetime) -> TimeDimensionRow:
    """Build one deterministic WIB-hour dim_time row."""
    local_time = timestamp.astimezone(MALANG_TIMEZONE)
    hour = local_time.hour
    day_of_week = local_time.weekday()
    time_key = (
        local_time.year * 1_000_000
        + local_time.month * 10_000
        + local_time.day * 100
        + hour
    )
    return {
        "time_key": time_key,
        "full_date": local_time.date(),
        "year": local_time.year,
        "month": local_time.month,
        "day": local_time.day,
        "hour": hour,
        "day_of_week": day_of_week,
        "day_name": DAY_NAMES[day_of_week],
        "is_weekend": day_of_week >= 5,
        "is_peak_hour": (6 <= hour <= 9) or (15 <= hour <= 18),
    }


def compute_route_performance(
    facts: Iterable[FactStopEventRecord],
) -> dict[str, Any]:
    """Aggregate 7-day route punctuality, missed stops, and average delay."""
    grouped: dict[str, dict[str, Any]] = {}
    for fact in facts:
        bucket = grouped.setdefault(
            fact.route_id,
            {
                "route_id": fact.route_id,
                "route_name": fact.route_name,
                "scheduled_stops": 0,
                "observed_stops": 0,
                "missed_stops": 0,
                "on_time_stops": 0,
                "late_stops": 0,
                "observed_delay_sum": 0,
            },
        )
        bucket["scheduled_stops"] += 1
        if fact.is_observed:
            bucket["observed_stops"] += 1
            bucket["observed_delay_sum"] += fact.delay_seconds
        if fact.is_on_time:
            bucket["on_time_stops"] += 1
        if fact.is_late:
            bucket["late_stops"] += 1
        if fact.is_missed:
            bucket["missed_stops"] += 1

    routes_summary: list[dict[str, Any]] = []
    for bucket in grouped.values():
        scheduled = bucket["scheduled_stops"]
        observed = bucket["observed_stops"]
        on_time = bucket["on_time_stops"]
        on_time_rate = round((100.0 * on_time / scheduled), 2) if scheduled > 0 else 0.0
        avg_delay = (
            round(bucket["observed_delay_sum"] / observed, 1)
            if observed > 0
            else 0.0
        )
        routes_summary.append(
            {
                "route_id": bucket["route_id"],
                "route_name": bucket["route_name"],
                "scheduled_stops": scheduled,
                "observed_stops": observed,
                "missed_stops": bucket["missed_stops"],
                "on_time_stops": on_time,
                "late_stops": bucket["late_stops"],
                "on_time_rate_pct": on_time_rate,
                "avg_delay_seconds": avg_delay,
            }
        )

    routes_summary.sort(
        key=lambda row: (
            -float(row["on_time_rate_pct"]),
            float(row["avg_delay_seconds"]),
            str(row["route_id"]),
        )
    )
    return {
        "routes": routes_summary,
        "best_route": routes_summary[0] if routes_summary else None,
        "worst_route": routes_summary[-1] if routes_summary else None,
    }


def load_mysql_dimension_master() -> dict[str, list[dict[str, Any]]]:
    """Fetch route, stop, and bus dimension master rows from MySQL."""
    import mysql.connector as mysql

    connection = mysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "pid"),
        password=os.getenv("MYSQL_PASSWORD", "change-me"),
        database=os.getenv("MYSQL_DATABASE", "pid"),
        connection_timeout=10,
    )
    try:
        with connection.cursor(dictionary=True) as cursor:
            cursor.execute(
                """
                SELECT r.route_id, r.route_name, r.cycle_duration_minutes,
                       COUNT(rs.stop_sequence) AS stop_count
                FROM routes r
                LEFT JOIN route_stops rs ON rs.route_id = r.route_id
                GROUP BY r.route_id, r.route_name, r.cycle_duration_minutes
                ORDER BY r.route_id
                """
            )
            routes = list(cursor.fetchall())
            cursor.execute(
                """
                SELECT stop_id, stop_name, latitude, longitude
                FROM stops
                ORDER BY stop_id
                """
            )
            stops = list(cursor.fetchall())
            cursor.execute(
                """
                SELECT bus_id, route_id, first_departure_time,
                       service_end_time, repeat_interval_minutes
                FROM bus_schedules
                ORDER BY bus_id
                """
            )
            buses = list(cursor.fetchall())
        return {"routes": routes, "stops": stops, "buses": buses}
    finally:
        connection.close()


def upsert_dimensions(
    connection: Any,
    master_rows: dict[str, list[dict[str, Any]]],
    timestamps: Iterable[datetime],
) -> dict[str, dict[str, int]]:
    """Idempotently upsert dim_route, dim_bus, dim_stop, and dim_time; return key maps."""
    time_rows_by_key: dict[int, TimeDimensionRow] = {}
    for ts in timestamps:
        row = build_time_dimension_row(ts)
        time_rows_by_key[row["time_key"]] = row

    with connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO dim_route (
                route_id, route_name, cycle_duration_minutes, stop_count, updated_at
            ) VALUES (%s, %s, %s, %s, NOW())
            ON CONFLICT (route_id) DO UPDATE SET
                route_name = EXCLUDED.route_name,
                cycle_duration_minutes = EXCLUDED.cycle_duration_minutes,
                stop_count = EXCLUDED.stop_count,
                updated_at = NOW()
            """,
            [
                (
                    str(r["route_id"]),
                    str(r["route_name"]),
                    int(r["cycle_duration_minutes"]),
                    int(r["stop_count"]),
                )
                for r in master_rows["routes"]
            ],
        )
        cursor.executemany(
            """
            INSERT INTO dim_bus (
                bus_id, route_id, capacity, first_departure_time,
                service_end_time, repeat_interval_minutes, updated_at
            ) VALUES (%s, %s, 40, %s, %s, %s, NOW())
            ON CONFLICT (bus_id) DO UPDATE SET
                route_id = EXCLUDED.route_id,
                first_departure_time = EXCLUDED.first_departure_time,
                service_end_time = EXCLUDED.service_end_time,
                repeat_interval_minutes = EXCLUDED.repeat_interval_minutes,
                updated_at = NOW()
            """,
            [
                (
                    str(b["bus_id"]),
                    str(b["route_id"]),
                    str(b["first_departure_time"]),
                    str(b["service_end_time"]),
                    int(b["repeat_interval_minutes"]),
                )
                for b in master_rows["buses"]
            ],
        )
        cursor.executemany(
            """
            INSERT INTO dim_stop (
                stop_id, stop_name, latitude, longitude, updated_at
            ) VALUES (%s, %s, %s, %s, NOW())
            ON CONFLICT (stop_id) DO UPDATE SET
                stop_name = EXCLUDED.stop_name,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                updated_at = NOW()
            """,
            [
                (
                    str(s["stop_id"]),
                    str(s["stop_name"]),
                    float(s["latitude"]),
                    float(s["longitude"]),
                )
                for s in master_rows["stops"]
            ],
        )
        if time_rows_by_key:
            cursor.executemany(
                """
                INSERT INTO dim_time (
                    time_key, full_date, year, month, day, hour,
                    day_of_week, day_name, is_weekend, is_peak_hour
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (time_key) DO UPDATE SET
                    full_date = EXCLUDED.full_date,
                    day_name = EXCLUDED.day_name,
                    is_weekend = EXCLUDED.is_weekend,
                    is_peak_hour = EXCLUDED.is_peak_hour
                """,
                [
                    (
                        int(row["time_key"]),
                        row["full_date"],
                        int(row["year"]),
                        int(row["month"]),
                        int(row["day"]),
                        int(row["hour"]),
                        int(row["day_of_week"]),
                        str(row["day_name"]),
                        bool(row["is_weekend"]),
                        bool(row["is_peak_hour"]),
                    )
                    for row in time_rows_by_key.values()
                ],
            )

        cursor.execute("SELECT route_id, route_key FROM dim_route")
        route_keys = {str(row[0]): int(row[1]) for row in cursor.fetchall()}
        cursor.execute("SELECT bus_id, bus_key FROM dim_bus")
        bus_keys = {str(row[0]): int(row[1]) for row in cursor.fetchall()}
        cursor.execute("SELECT stop_id, stop_key FROM dim_stop")
        stop_keys = {str(row[0]): int(row[1]) for row in cursor.fetchall()}

    return {"routes": route_keys, "buses": bus_keys, "stops": stop_keys}


def upsert_fact_stop_events(
    connection: Any,
    facts: list[FactStopEventRecord],
    key_maps: dict[str, dict[str, int]],
) -> int:
    """Idempotently upsert fact_stop_event rows on event_natural_key."""
    if not facts:
        return 0

    rows = []
    for fact in facts:
        time_row = build_time_dimension_row(fact.scheduled_time)
        rows.append(
            (
                fact.event_natural_key,
                key_maps["buses"][fact.bus_id],
                key_maps["routes"][fact.route_id],
                key_maps["stops"][fact.stop_id],
                int(time_row["time_key"]),
                fact.scheduled_time,
                fact.observed_time,
                fact.departure_time,
                fact.status,
                fact.is_observed,
                fact.is_on_time,
                fact.is_late,
                fact.is_missed,
                int(fact.delay_seconds),
                int(fact.passengers_in),
                int(fact.passengers_out),
                int(fact.occupancy),
                fact.source,
            )
        )

    with connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO fact_stop_event (
                event_natural_key, bus_key, route_key, stop_key, time_key,
                scheduled_time, observed_time, departure_time,
                status, is_observed, is_on_time, is_late, is_missed,
                delay_seconds, passengers_in, passengers_out, occupancy,
                source, updated_at
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, NOW()
            )
            ON CONFLICT (event_natural_key) DO UPDATE SET
                bus_key = EXCLUDED.bus_key,
                route_key = EXCLUDED.route_key,
                stop_key = EXCLUDED.stop_key,
                time_key = EXCLUDED.time_key,
                scheduled_time = EXCLUDED.scheduled_time,
                observed_time = EXCLUDED.observed_time,
                departure_time = COALESCE(EXCLUDED.departure_time, fact_stop_event.departure_time),
                status = EXCLUDED.status,
                is_observed = EXCLUDED.is_observed,
                is_on_time = EXCLUDED.is_on_time,
                is_late = EXCLUDED.is_late,
                is_missed = EXCLUDED.is_missed,
                delay_seconds = EXCLUDED.delay_seconds,
                passengers_in = EXCLUDED.passengers_in,
                passengers_out = EXCLUDED.passengers_out,
                occupancy = EXCLUDED.occupancy,
                source = EXCLUDED.source,
                updated_at = NOW()
            """,
            rows,
        )
    return len(rows)


def upsert_batch_data_quality_report(
    connection: Any,
    run_id: str,
    injected_counts: dict[str, int],
    detected_counts: dict[str, int],
    handled_counts: dict[str, int],
) -> None:
    """Persist per-type batch ETL data-quality counts idempotently."""
    rows = [
        (
            dirty_type,
            DISPOSITIONS[dirty_type],
            int(injected_counts.get(dirty_type, 0)),
            int(detected_counts.get(dirty_type, 0)),
            int(handled_counts.get(dirty_type, 0)),
            run_id,
        )
        for dirty_type in DIRTY_TYPES
    ]
    with connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO batch_data_quality_reports (
                dirty_type, disposition, injected_count,
                detected_count, handled_count, last_run_id, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (dirty_type) DO UPDATE SET
                disposition = EXCLUDED.disposition,
                injected_count = EXCLUDED.injected_count,
                detected_count = EXCLUDED.detected_count,
                handled_count = EXCLUDED.handled_count,
                last_run_id = EXCLUDED.last_run_id,
                updated_at = NOW()
            """,
            rows,
        )


def query_route_performance(
    connection: Any, days: int = 7
) -> dict[str, object]:
    """Query 7-day route comparison metrics directly from the star schema."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT MAX(scheduled_time), MIN(scheduled_time) FROM fact_stop_event")
        bounds = cursor.fetchone()
        max_time = bounds[0] if bounds else None
        if max_time is None:
            return {
                "window_days": days,
                "window_start": None,
                "window_end": None,
                "routes": [],
                "best_route": None,
                "worst_route": None,
            }

        window_end = max_time
        window_start = window_end - timedelta(days=days)
        cursor.execute(
            """
            SELECT
                r.route_id,
                r.route_name,
                COUNT(*)::bigint AS scheduled_stops,
                SUM(CASE WHEN f.is_observed THEN 1 ELSE 0 END)::bigint AS observed_stops,
                SUM(CASE WHEN f.is_missed THEN 1 ELSE 0 END)::bigint AS missed_stops,
                SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END)::bigint AS on_time_stops,
                SUM(CASE WHEN f.is_late THEN 1 ELSE 0 END)::bigint AS late_stops,
                COALESCE(
                    ROUND(
                        100.0 * SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END)
                        / NULLIF(COUNT(*), 0),
                        2
                    ),
                    0.0
                )::double precision AS on_time_rate_pct,
                COALESCE(
                    ROUND(
                        AVG(CASE WHEN f.is_observed THEN f.delay_seconds END)::numeric,
                        1
                    ),
                    0.0
                )::double precision AS avg_delay_seconds
            FROM fact_stop_event f
            JOIN dim_route r ON r.route_key = f.route_key
            WHERE f.scheduled_time > %s AND f.scheduled_time <= %s
            GROUP BY r.route_id, r.route_name
            ORDER BY on_time_rate_pct DESC, avg_delay_seconds ASC, r.route_id ASC
            """,
            (window_start, window_end),
        )
        rows = cursor.fetchall()

    routes = [
        {
            "route_id": str(row[0]),
            "route_name": str(row[1]),
            "scheduled_stops": int(row[2]),
            "observed_stops": int(row[3]),
            "missed_stops": int(row[4]),
            "on_time_stops": int(row[5]),
            "late_stops": int(row[6]),
            "on_time_rate_pct": float(row[7]),
            "avg_delay_seconds": float(row[8]),
        }
        for row in rows
    ]
    return {
        "window_days": days,
        "window_start": window_start.astimezone(timezone.utc).isoformat(),
        "window_end": window_end.astimezone(timezone.utc).isoformat(),
        "routes": routes,
        "best_route": routes[0] if routes else None,
        "worst_route": routes[-1] if routes else None,
    }


def query_batch_data_quality(connection: Any) -> list[dict[str, object]]:
    """Query per-type batch ETL data-quality counts from PostgreSQL."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT dirty_type, disposition, injected_count,
                   detected_count, handled_count, last_run_id, updated_at
            FROM batch_data_quality_reports
            ORDER BY dirty_type
            """
        )
        rows = cursor.fetchall()

    by_type = {str(row[0]): row for row in rows}
    results: list[dict[str, object]] = []
    for dirty_type in DIRTY_TYPES:
        row = by_type.get(dirty_type)
        if row is None:
            results.append(
                {
                    "dirty_type": dirty_type,
                    "disposition": DISPOSITIONS[dirty_type],
                    "injected_count": 0,
                    "detected_count": 0,
                    "handled_count": 0,
                    "last_run_id": None,
                    "updated_at": None,
                }
            )
        else:
            results.append(
                {
                    "dirty_type": dirty_type,
                    "disposition": str(row[1]),
                    "injected_count": int(row[2]),
                    "detected_count": int(row[3]),
                    "handled_count": int(row[4]),
                    "last_run_id": str(row[5]),
                    "updated_at": (
                        row[6].astimezone(timezone.utc).isoformat()
                        if row[6] is not None
                        else None
                    ),
                }
            )
    return results

