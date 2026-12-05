
"""Flask API and dashboard for live and historical fleet views."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from flask import Flask, jsonify, render_template, request
from psycopg.rows import dict_row

app = Flask(__name__)


def _connect() -> psycopg.Connection[Any]:
    return psycopg.connect(
        os.environ["POSTGRES_DSN"],
        connect_timeout=3,
        row_factory=dict_row,
    )


def _iso_utc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@app.get("/health")
def health():
    return {"status": "ok"}, 200


@app.get("/api/positions")
def positions():
    try:
        with _connect() as connection:
            rows = connection.execute(
                """
                SELECT bus_id, message_id, route_id, event_timestamp,
                       latitude, longitude, speed_kmh, occupancy, status
                FROM streaming.current_positions
                ORDER BY bus_id
                """
            ).fetchall()

        for row in rows:
            row["event_timestamp"] = _iso_utc(row["event_timestamp"])

        return {"positions": rows}

    except psycopg.OperationalError as error:
        return {"error": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"positions": []}


@app.get("/api/kpis")
def kpis():
    try:
        with _connect() as connection:
            fleet = connection.execute(
                """
                SELECT
                    COUNT(*) AS total_buses,
                    COUNT(*) FILTER (WHERE status = 'moving') AS moving_buses,
                    COUNT(*) FILTER (WHERE status = 'stopped') AS stopped_buses,
                    ROUND(AVG(speed_kmh)::numeric, 2) AS average_speed_kmh,
                    COALESCE(SUM(occupancy), 0) AS total_passengers
                FROM streaming.current_positions
                """
            ).fetchone()

            windows = {}
            for minutes in (1, 15):
                rows = connection.execute(
                    """
                    SELECT route_id, window_start, average_speed_kmh,
                           moving_count, stopped_count
                    FROM streaming.kpi_windows
                    WHERE window_minutes = %s
                    ORDER BY window_start DESC, route_id
                    LIMIT 4
                    """,
                    (minutes,),
                ).fetchall()

                for row in rows:
                    row["window_start"] = _iso_utc(row["window_start"])

                windows[f"{minutes}_minute"] = rows

        return {"fleet": fleet, "windows": windows}

    except psycopg.OperationalError as error:
        return {"error": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {
            "fleet": {},
            "windows": {"1_minute": [], "15_minute": []},
        }


@app.get("/api/buses")
def buses():
    try:
        with _connect() as connection:
            rows = connection.execute(
                """
                SELECT bus_id, MAX(route_id) AS route_id
                FROM streaming.telemetry_events
                GROUP BY bus_id
                ORDER BY bus_id
                """
            ).fetchall()

        return {"buses": rows}

    except psycopg.OperationalError as error:
        return {"error": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"buses": []}


@app.get("/api/history")
def history():
    bus_id = request.args.get("bus_id", "").strip()

    if not bus_id:
        return {"error": "Parameter bus_id wajib diisi."}, 400

    try:
        end_time = _parse_datetime(
            request.args.get("to") or datetime.now(timezone.utc).isoformat()
        )
        start_time = _parse_datetime(
            request.args.get("from")
            or (end_time - timedelta(hours=6)).isoformat()
        )

        if start_time >= end_time:
            return {"error": "Waktu mulai harus sebelum waktu selesai."}, 400

        if end_time - start_time > timedelta(days=7):
            return {"error": "Rentang maksimal riwayat adalah 7 hari."}, 400

        limit = min(max(int(request.args.get("limit", 5000)), 1), 5000)

        with _connect() as connection:
            rows = connection.execute(
                """
                SELECT message_id, bus_id, route_id, event_timestamp,
                       latitude, longitude, speed_kmh, occupancy
                FROM streaming.telemetry_events
                WHERE bus_id = %s
                  AND event_timestamp >= %s
                  AND event_timestamp <= %s
                  AND latitude IS NOT NULL
                  AND longitude IS NOT NULL
                ORDER BY event_timestamp ASC
                LIMIT %s
                """,
                (bus_id, start_time, end_time, limit),
            ).fetchall()

        for row in rows:
            row["event_timestamp"] = _iso_utc(row["event_timestamp"])

        return {
            "bus_id": bus_id,
            "from": start_time.isoformat(),
            "to": end_time.isoformat(),
            "count": len(rows),
            "points": rows,
        }

    except ValueError:
        return {"error": "Format waktu atau limit tidak valid."}, 400
    except psycopg.OperationalError as error:
        return {"error": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"bus_id": bus_id, "count": 0, "points": []}


@app.get("/api/alerts")
def alerts():
    try:
        with _connect() as connection:
            rows = connection.execute(
                """
                SELECT alert_id, alert_type, bus_id, route_id, terminal_id,
                       event_timestamp,
                       COALESCE(source_message_id, message_id) AS source_message_id,
                       details
                FROM streaming.alerts
                ORDER BY event_timestamp DESC
                LIMIT 50
                """
            ).fetchall()

        for row in rows:
            row["event_timestamp"] = _iso_utc(row["event_timestamp"])

        return {"alerts": rows}

    except psycopg.OperationalError as error:
        return {"error": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"alerts": []}


@app.get("/api/routes/performance")
def route_performance():
    try:
        with _connect() as connection:
            rows = connection.execute(
                """
                SELECT r.route_id, r.route_name,
                    COUNT(*) AS scheduled_stops,
                    COUNT(*) FILTER (WHERE f.is_missed) AS missed_stops,
                    COUNT(*) FILTER (WHERE f.is_on_time) AS on_time_stops,
                    ROUND(
                        100.0 * COUNT(*) FILTER (WHERE f.is_on_time)
                        / NULLIF(COUNT(*), 0), 2
                    ) AS on_time_rate_percent,
                    ROUND(
                        AVG(f.delay_seconds) FILTER (WHERE NOT f.is_missed), 1
                    ) AS average_delay_seconds
                FROM warehouse.fact_stop_visit f
                JOIN warehouse.dim_route r ON r.route_key = f.route_key
                JOIN warehouse.dim_date d ON d.date_key = f.scheduled_date_key
                WHERE d.calendar_date >= CURRENT_DATE - INTERVAL '6 days'
                GROUP BY r.route_id, r.route_name
                ORDER BY on_time_rate_percent DESC NULLS LAST
                """
            ).fetchall()

        return {"routes": rows, "period_days": 7}

    except psycopg.OperationalError as error:
        return {"error": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"routes": [], "period_days": 7}


@app.get("/")
def index():
    return render_template(
        "index.html",
        tile_url=os.getenv(
            "MAP_TILE_URL",
            "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
        ),
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
