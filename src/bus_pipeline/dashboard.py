"""Flask views for current bus positions."""

from __future__ import annotations

import os
from datetime import timezone

import psycopg
from flask import Flask, jsonify, render_template
from psycopg.rows import dict_row


app = Flask(__name__)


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


@app.get("/health")
def health() -> tuple[dict[str, str], int]:
    return {"status": "ok"}, 200


@app.get("/api/positions")
def positions() -> tuple[dict[str, object], int] | dict[str, object]:
    try:
        return {"positions": read_positions()}
    except psycopg.OperationalError as error:
        return {"error": "Current positions are temporarily unavailable", "detail": str(error)}, 503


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
