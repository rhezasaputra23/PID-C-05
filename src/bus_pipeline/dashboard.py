"""Read-only Flask API and map for live and historical fleet views."""

from __future__ import annotations

import os
from datetime import timezone
from typing import Any

import psycopg
from flask import Flask, jsonify, render_template
from psycopg.rows import dict_row


app = Flask(__name__)


def _connect() -> psycopg.Connection[Any]:
    return psycopg.connect(
        os.environ["POSTGRES_DSN"], connect_timeout=3, row_factory=dict_row
    )


@app.get("/health")
def health() -> tuple[dict[str, str], int]:
    return {"status": "ok"}, 200


@app.get("/api/positions")
def positions() -> tuple[dict[str, Any], int] | dict[str, Any]:
    try:
        with _connect() as connection:
            rows = connection.execute(
                """SELECT bus_id,message_id,route_id,event_timestamp,latitude,longitude,
                speed_kmh,occupancy,status FROM streaming.current_positions ORDER BY bus_id"""
            ).fetchall()
        for row in rows:
            row["event_timestamp"] = row["event_timestamp"].astimezone(timezone.utc).isoformat()
        return {"positions": rows}
    except psycopg.OperationalError as error:
        return {"error": "Live positions are temporarily unavailable", "detail": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"positions": []}


@app.get("/api/kpis")
def kpis() -> tuple[dict[str, Any], int] | dict[str, Any]:
    try:
        with _connect() as connection:
            result: dict[str, list[dict[str, Any]]] = {}
            for minutes in (1, 15):
                rows = connection.execute(
                    """SELECT route_id,window_start,average_speed_kmh,moving_count,stopped_count
                    FROM streaming.kpi_windows WHERE window_minutes=%s
                    ORDER BY window_start DESC,route_id LIMIT 4""",
                    (minutes,),
                ).fetchall()
                for row in rows:
                    row["window_start"] = row["window_start"].astimezone(timezone.utc).isoformat()
                result[f"{minutes}_minute"] = rows
        return {"windows": result}
    except psycopg.OperationalError as error:
        return {"error": "Live KPIs are temporarily unavailable", "detail": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"windows": {"1_minute": [], "15_minute": []}}


@app.get("/api/alerts")
def alerts() -> tuple[dict[str, Any], int] | dict[str, Any]:
    try:
        with _connect() as connection:
            rows = connection.execute(
                """SELECT alert_id,alert_type,bus_id,route_id,terminal_id,event_timestamp,
                COALESCE(source_message_id,message_id) AS source_message_id,details
                FROM streaming.alerts ORDER BY event_timestamp DESC LIMIT 50"""
            ).fetchall()
        for row in rows:
            row["event_timestamp"] = row["event_timestamp"].astimezone(timezone.utc).isoformat()
        return {"alerts": rows}
    except psycopg.OperationalError as error:
        return {"error": "Alerts are temporarily unavailable", "detail": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"alerts": []}


@app.get("/api/routes/performance")
def route_performance() -> tuple[dict[str, Any], int] | dict[str, Any]:
    try:
        with _connect() as connection:
            rows = connection.execute(
                """SELECT r.route_id, r.route_name,
                COUNT(*) AS scheduled_stops,
                COUNT(*) FILTER (WHERE f.is_missed) AS missed_stops,
                COUNT(*) FILTER (WHERE f.is_on_time) AS on_time_stops,
                ROUND(100.0 * COUNT(*) FILTER (WHERE f.is_on_time) / NULLIF(COUNT(*),0), 2) AS on_time_rate_percent,
                ROUND(AVG(f.delay_seconds) FILTER (WHERE NOT f.is_missed), 1) AS average_delay_seconds
                FROM warehouse.fact_stop_visit f
                JOIN warehouse.dim_route r ON r.route_key=f.route_key
                JOIN warehouse.dim_date d ON d.date_key=f.scheduled_date_key
                WHERE d.calendar_date >= CURRENT_DATE - INTERVAL '6 days'
                GROUP BY r.route_id,r.route_name ORDER BY on_time_rate_percent DESC NULLS LAST"""
            ).fetchall()
        return {"routes": rows, "period_days": 7}
    except psycopg.OperationalError as error:
        return {"error": "Historical route performance is temporarily unavailable", "detail": str(error)}, 503
    except psycopg.errors.UndefinedTable:
        return {"routes": [], "period_days": 7}


@app.get("/")
def index() -> str:
    return render_template(
        "index.html",
        tile_url=os.getenv(
            "MAP_TILE_URL", "https://tile.openstreetmap.org/{z}/{x}/{y}.png"
        ),
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
