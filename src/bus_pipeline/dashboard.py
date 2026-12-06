"""Flask views for current bus positions."""

from __future__ import annotations

import json
import os
from datetime import timezone

import mysql.connector as mysql
import psycopg
from flask import Flask, jsonify, render_template
from psycopg.rows import dict_row

from .data_quality import DIRTY_TYPES, DISPOSITIONS
from .kpi import KPI_WINDOWS_MINUTES
from .signature import ensure_signature_schema
from .warehouse import (
    ensure_warehouse_schema,
    query_batch_data_quality,
    query_route_performance,
)


app = Flask(__name__)


def _connect_postgres(*, row_factory: object | None = None, timeout: int = 3) -> psycopg.Connection[object]:
    kwargs: dict[str, object] = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "pid"),
        "user": os.getenv("POSTGRES_USER", "pid"),
        "password": os.getenv("POSTGRES_PASSWORD", "change-me"),
        "connect_timeout": timeout,
    }
    if row_factory is not None:
        kwargs["row_factory"] = row_factory
    return psycopg.connect(**kwargs)


def read_positions() -> list[dict[str, object]]:
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=3,
        row_factory=dict_row,
    ) as connection:
        rows = connection.execute(
            """
            SELECT bus_id, message_id, device_id, route_id, event_time,
                   latitude, longitude, speed_kmh, heading,
                   passengers_in, passengers_out, occupancy
            FROM current_positions
            ORDER BY bus_id
            """
        ).fetchall()

    return [
        {
            **row,
            "event_time": row["event_time"].astimezone(timezone.utc).isoformat(),
        }
        for row in rows
    ]


def read_signature_feed() -> dict[str, list[dict[str, object]]]:
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=3,
        row_factory=dict_row,
    ) as connection:
        events = connection.execute(
            """
            SELECT bus_id, route_id, stop_id, stop_name, event_type,
                   event_time, scheduled_time, delay_seconds
            FROM stop_events
            ORDER BY event_time DESC, event_id DESC
            LIMIT 20
            """
        ).fetchall()
        alerts = connection.execute(
            """
            SELECT bus_id, route_id, alert_type, event_time, stop_id,
                   resolved_at, observed_value, threshold_value, details
            FROM signature_alerts
            ORDER BY event_time DESC, alert_id DESC
            LIMIT 20
            """
        ).fetchall()

    return {
        "events": [
            {
                **event,
                "event_time": event["event_time"].astimezone(timezone.utc).isoformat(),
                "scheduled_time": (
                    event["scheduled_time"].astimezone(timezone.utc).isoformat()
                    if event["scheduled_time"] is not None
                    else None
                ),
            }
            for event in events
        ],
        "alerts": [
            {
                **alert,
                "event_time": alert["event_time"].astimezone(timezone.utc).isoformat(),
                "resolved_at": (
                    alert["resolved_at"].astimezone(timezone.utc).isoformat()
                    if alert["resolved_at"] is not None
                    else None
                ),
            }
            for alert in alerts
        ],
    }


def read_mysql_rows(query: str) -> list[dict[str, object]]:
    connection = mysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        database=os.getenv("MYSQL_DATABASE", "pid"),
        user=os.getenv("MYSQL_USER", "pid"),
        password=os.getenv("MYSQL_PASSWORD", "change-me"),
        connection_timeout=3,
    )
    try:
        with connection.cursor(dictionary=True) as cursor:
            cursor.execute(query)
            return cursor.fetchall()
    finally:
        connection.close()


def read_stops() -> list[dict[str, object]]:
    rows = read_mysql_rows(
        """
        SELECT stops.stop_id, stops.stop_name, stops.latitude,
               stops.longitude,
               GROUP_CONCAT(
                   DISTINCT route_stops.route_id
                   ORDER BY route_stops.route_id
               ) AS route_ids
        FROM route_stops
        JOIN stops ON stops.stop_id = route_stops.stop_id
        GROUP BY stops.stop_id, stops.stop_name,
                 stops.latitude, stops.longitude
        ORDER BY stops.stop_id
        """
    )
    return [
        {
            "stop_id": row["stop_id"],
            "name": row["stop_name"],
            "latitude": float(row["latitude"]),
            "longitude": float(row["longitude"]),
            "route_ids": row["route_ids"].split(","),
        }
        for row in rows
    ]


def read_routes() -> list[dict[str, object]]:
    rows = read_mysql_rows(
        """
        SELECT route_id, route_name, road_geometry_json
        FROM routes
        ORDER BY route_id
        """
    )
    return [
        {
            "route_id": row["route_id"],
            "name": row["route_name"],
            "points": [
                {"latitude": float(latitude), "longitude": float(longitude)}
                for longitude, latitude in json.loads(row["road_geometry_json"])
            ],
        }
        for row in rows
    ]


def read_data_quality() -> list[dict[str, object]]:
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=3,
        row_factory=dict_row,
    ) as connection:
        rows = connection.execute(
            """
            SELECT dirty_type, disposition,
                   injected_count, detected_count, handled_count, updated_at
            FROM data_quality_counts
            ORDER BY dirty_type
            """
        ).fetchall()

    by_type = {str(row["dirty_type"]): row for row in rows}
    result: list[dict[str, object]] = []
    for dirty_type in DIRTY_TYPES:
        row = by_type.get(dirty_type)
        if row is None:
            result.append(
                {
                    "dirty_type": dirty_type,
                    "disposition": DISPOSITIONS[dirty_type],
                    "injected_count": 0,
                    "detected_count": 0,
                    "handled_count": 0,
                    "updated_at": None,
                }
            )
        else:
            result.append(
                {
                    "dirty_type": dirty_type,
                    "disposition": row["disposition"],
                    "injected_count": int(row["injected_count"]),
                    "detected_count": int(row["detected_count"]),
                    "handled_count": int(row["handled_count"]),
                    "updated_at": (
                        row["updated_at"].astimezone(timezone.utc).isoformat()
                        if row["updated_at"] is not None
                        else None
                    ),
                }
            )
    return result


def read_window_kpis() -> list[dict[str, object]]:
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=3,
        row_factory=dict_row,
    ) as connection:
        rows = connection.execute(
            """
            SELECT window_minutes, window_start, window_end,
                   avg_speed_kmh, moving_buses, stopped_buses,
                   sample_count, updated_at
            FROM streaming_window_kpis
            ORDER BY window_minutes
            """
        ).fetchall()

    by_window = {int(row["window_minutes"]): row for row in rows}
    result: list[dict[str, object]] = []
    for window_minutes in KPI_WINDOWS_MINUTES:
        row = by_window.get(window_minutes)
        if row is None:
            result.append(
                {
                    "window_minutes": window_minutes,
                    "window_start": None,
                    "window_end": None,
                    "avg_speed_kmh": 0.0,
                    "moving_buses": 0,
                    "stopped_buses": 0,
                    "sample_count": 0,
                    "updated_at": None,
                }
            )
        else:
            result.append(
                {
                    "window_minutes": window_minutes,
                    "window_start": row["window_start"].astimezone(timezone.utc).isoformat(),
                    "window_end": row["window_end"].astimezone(timezone.utc).isoformat(),
                    "avg_speed_kmh": float(row["avg_speed_kmh"]),
                    "moving_buses": int(row["moving_buses"]),
                    "stopped_buses": int(row["stopped_buses"]),
                    "sample_count": int(row["sample_count"]),
                    "updated_at": row["updated_at"].astimezone(timezone.utc).isoformat(),
                }
            )
    return result


def read_historical_routes(days: int = 7) -> dict[str, object]:
    with _connect_postgres() as connection:
        return query_route_performance(connection, days=days)


def read_batch_data_quality() -> list[dict[str, object]]:
    with _connect_postgres() as connection:
        return query_batch_data_quality(connection)


@app.get("/health")
def health() -> tuple[dict[str, str], int]:
    return {"status": "ok"}, 200


@app.get("/api/positions")
def positions() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"positions": read_positions()}
    except psycopg.OperationalError as error:
        return {"error": "Current positions are temporarily unavailable", "detail": str(error)}, 503


@app.get("/api/signature")
def signature() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return read_signature_feed()
    except psycopg.OperationalError as error:
        return {
            "error": "Signature events are temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/api/stops")
def stops() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"stops": read_stops()}
    except mysql.Error as error:
        return {
            "error": "Stop master data is temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/api/routes")
def routes() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"routes": read_routes()}
    except mysql.Error as error:
        return {
            "error": "Route master data is temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/api/data-quality")
def data_quality() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"counts": read_data_quality()}
    except psycopg.OperationalError as error:
        return {
            "error": "Data quality counts are temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/api/kpis")
def kpis() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"windows": read_window_kpis()}
    except psycopg.OperationalError as error:
        return {
            "error": "Streaming KPIs are temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/api/historical/routes")
def historical_routes() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return read_historical_routes(days=7)
    except psycopg.Error as error:
        return {
            "error": "Historical route comparison is temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/api/historical/data-quality")
def historical_data_quality() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"counts": read_batch_data_quality()}
    except psycopg.Error as error:
        return {
            "error": "Batch data quality counts are temporarily unavailable",
            "detail": str(error),
        }, 503


@app.get("/")
def index() -> str:
    return render_template(
        "index.html",
        tile_url=os.getenv(
            "MAP_TILE_URL", "https://tile.openstreetmap.org/{z}/{x}/{y}.png"
        ),
    )


if __name__ == "__main__":
    with _connect_postgres(timeout=10) as connection:
        ensure_signature_schema(connection)
        ensure_warehouse_schema(connection)
    app.run(host="0.0.0.0", port=5000)
