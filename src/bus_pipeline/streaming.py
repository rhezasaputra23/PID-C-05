"""Spark Structured Streaming sink for raw, current, KPI, and alert records."""

from __future__ import annotations

import json
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError
from pyspark.sql import SparkSession
from pyspark.sql.functions import array_contains, avg, col, from_json, sum as spark_sum, to_timestamp, when, window
from pyspark.sql.types import ArrayType
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


MESSAGE_SCHEMA = StructType(
    [
        StructField("message_id", StringType()),
        StructField("run_id", StringType()),
        StructField("bus_id", StringType()),
        StructField("device_id", StringType()),
        StructField("route_id", StringType()),
        StructField("trip_id", StringType()),
        StructField("target_terminal_id", StringType()),
        StructField("scheduled_arrival_at", StringType()),
        StructField(
            "scheduled_visits",
            ArrayType(
                StructType(
                    [
                        StructField("visit_id", StringType()),
                        StructField("terminal_id", StringType()),
                        StructField("scheduled_arrival_at", StringType()),
                        StructField("direction", StringType()),
                    ]
                )
            ),
        ),
        StructField("timestamp", StringType()),
        StructField(
            "data",
            StructType(
                [
                    StructField("lat", DoubleType()),
                    StructField("lon", DoubleType()),
                    StructField("speed_kmh", DoubleType()),
                    StructField("heading", DoubleType()),
                    StructField("passengers_in", IntegerType()),
                    StructField("passengers_out", IntegerType()),
                    StructField("occupancy", IntegerType()),
                ]
            ),
        ),
        StructField("quality_flags", ArrayType(StringType())),
    ]
)

CREATE_STREAM_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS streaming;
CREATE TABLE IF NOT EXISTS streaming.telemetry_events (
    message_id TEXT PRIMARY KEY, bus_id TEXT NOT NULL, route_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL, received_at TIMESTAMPTZ NOT NULL,
    latitude DOUBLE PRECISION, longitude DOUBLE PRECISION,
    speed_kmh DOUBLE PRECISION NOT NULL, heading DOUBLE PRECISION,
    occupancy INTEGER NOT NULL, quality_flags JSONB NOT NULL,
    realtime_eligible BOOLEAN NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_stream_events_time ON streaming.telemetry_events(event_timestamp DESC);
CREATE TABLE IF NOT EXISTS streaming.current_positions (
    bus_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, route_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL, latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL, speed_kmh DOUBLE PRECISION NOT NULL,
    heading DOUBLE PRECISION, occupancy INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('moving', 'stopped'))
);
CREATE TABLE IF NOT EXISTS streaming.alerts (
    alert_id TEXT PRIMARY KEY, alert_type TEXT NOT NULL, bus_id TEXT NOT NULL,
    route_id TEXT NOT NULL, event_timestamp TIMESTAMPTZ NOT NULL,
    message_id TEXT, details JSONB NOT NULL,
    run_id TEXT, terminal_id TEXT, source_message_id TEXT
);
ALTER TABLE streaming.alerts ALTER COLUMN message_id DROP NOT NULL;
ALTER TABLE streaming.alerts ADD COLUMN IF NOT EXISTS run_id TEXT;
ALTER TABLE streaming.alerts ADD COLUMN IF NOT EXISTS terminal_id TEXT;
ALTER TABLE streaming.alerts ADD COLUMN IF NOT EXISTS source_message_id TEXT;
CREATE TABLE IF NOT EXISTS streaming.terminal_visits (
    visit_id TEXT PRIMARY KEY, run_id TEXT NOT NULL,
    bus_id TEXT NOT NULL, route_id TEXT NOT NULL, terminal_id TEXT NOT NULL,
    scheduled_arrival_at TIMESTAMPTZ NOT NULL,
    actual_arrival_at TIMESTAMPTZ, actual_departure_at TIMESTAMPTZ,
    event_timestamp TIMESTAMPTZ NOT NULL, is_missed BOOLEAN NOT NULL,
    source_message_id TEXT
);
ALTER TABLE streaming.terminal_visits ADD COLUMN IF NOT EXISTS source_message_id TEXT;
CREATE TABLE IF NOT EXISTS streaming.terminal_presence (
    bus_id TEXT PRIMARY KEY, terminal_id TEXT NOT NULL,
    visit_id TEXT, is_inside BOOLEAN NOT NULL
);
CREATE TABLE IF NOT EXISTS streaming.bus_deviation_state (
    bus_id TEXT PRIMARY KEY, route_id TEXT NOT NULL,
    outside_count INTEGER NOT NULL DEFAULT 0, inside_count INTEGER NOT NULL DEFAULT 0,
    is_deviating BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE TABLE IF NOT EXISTS streaming.kpi_windows (
    window_start TIMESTAMPTZ NOT NULL, window_minutes INTEGER NOT NULL,
    route_id TEXT NOT NULL, average_speed_kmh DOUBLE PRECISION NOT NULL,
    moving_count BIGINT NOT NULL, stopped_count BIGINT NOT NULL,
    PRIMARY KEY (window_start, window_minutes, route_id)
);
"""


def _ensure_stream_schema(cursor: Any) -> None:
    for statement in CREATE_STREAM_SCHEMA.split(";"):
        if statement.strip():
            cursor.execute(statement)


def _database_connections() -> tuple[MongoClient, Any]:
    mongo = MongoClient(
        os.environ["MONGO_URI"], serverSelectionTimeoutMS=10_000
    )
    postgres = psycopg.connect(os.environ["POSTGRES_DSN"], connect_timeout=10)
    return mongo, postgres


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius = 6_371_000
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi, d_lambda = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    value = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    return 2 * radius * math.asin(math.sqrt(value))


def _route_vertices() -> dict[str, list[tuple[float, float]]]:
    routes_path = Path(os.getenv("ROUTES_PATH", "/opt/app/routes/route_paths.json"))
    with routes_path.open(encoding="utf-8") as file:
        paths = json.load(file)["route_paths"]
    return {
        route["route_id"]: [
            (coordinate[1], coordinate[0])
            for direction in ("outbound", "return")
            for coordinate in route[direction]["geometry"]["coordinates"][::10]
        ]
        for route in paths
    }


def _terminal_metadata() -> tuple[dict[str, dict[str, Any]], dict[str, list[str]]]:
    route_dir = Path(os.getenv("ROUTES_PATH", "/opt/app/routes/route_paths.json")).parent
    with (route_dir / "stops.json").open(encoding="utf-8") as file:
        stops = {
            stop["stop_id"]: stop for stop in json.load(file)["stops"]
        }
    with (route_dir / "routes.json").open(encoding="utf-8") as file:
        routes = {
            route["route_id"]: [
                route["start_terminal_id"],
                route["end_terminal_id"],
            ]
            for route in json.load(file)["routes"]
        }
    return stops, routes


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(
        timezone.utc
    )


def _save_missed_visits(
    cursor: Any,
    message: dict[str, Any],
    event_time: datetime,
    visits_collection: Any,
    alerts_collection: Any,
) -> None:
    for scheduled in message.get("scheduled_visits") or []:
        scheduled_at = _parse_timestamp(scheduled["scheduled_arrival_at"])
        if event_time <= scheduled_at + timedelta(minutes=10):
            continue
        visit_id = scheduled["visit_id"]
        cursor.execute(
            "SELECT is_missed FROM streaming.terminal_visits WHERE visit_id=%s",
            (visit_id,),
        )
        if cursor.fetchone() is not None:
            continue

        visit = {
            "visit_id": visit_id,
            "run_id": message["run_id"],
            "bus_id": message["bus_id"],
            "route_id": message["route_id"],
            "terminal_id": scheduled["terminal_id"],
            "scheduled_arrival_at": scheduled_at,
            "actual_arrival_at": None,
            "actual_departure_at": None,
            "event_timestamp": event_time,
            "is_missed": True,
            "source_message_id": message["message_id"],
        }
        cursor.execute(
            """INSERT INTO streaming.terminal_visits
            (visit_id,run_id,bus_id,route_id,terminal_id,scheduled_arrival_at,
             actual_arrival_at,actual_departure_at,event_timestamp,is_missed,source_message_id)
            VALUES (%s,%s,%s,%s,%s,%s,NULL,NULL,%s,TRUE,%s)
            ON CONFLICT (visit_id) DO NOTHING RETURNING visit_id""",
            (
                visit_id, message["run_id"], message["bus_id"],
                message["route_id"], scheduled["terminal_id"], scheduled_at,
                event_time, message["message_id"],
            ),
        )
        if cursor.fetchone() is None:
            continue
        visits_collection.replace_one({"visit_id": visit_id}, visit, upsert=True)
        alert = {
            "alert_id": f"missed-stop:{visit_id}",
            "alert_type": "missed_stop",
            "run_id": message["run_id"],
            "bus_id": message["bus_id"],
            "route_id": message["route_id"],
            "terminal_id": scheduled["terminal_id"],
            "event_timestamp": event_time,
            "source_message_id": message["message_id"],
            "details": {"visit_id": visit_id},
        }
        cursor.execute(
            """INSERT INTO streaming.alerts
            (alert_id,alert_type,bus_id,route_id,event_timestamp,message_id,
             details,run_id,terminal_id,source_message_id)
            VALUES (%s,'missed_stop',%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (alert_id) DO NOTHING""",
            (
                alert["alert_id"], message["bus_id"], message["route_id"],
                event_time, message["message_id"], Jsonb(alert["details"]),
                message["run_id"], scheduled["terminal_id"], message["message_id"],
            ),
        )
        alerts_collection.replace_one(
            {"alert_id": alert["alert_id"]}, alert, upsert=True
        )


def _save_terminal_transition(
    cursor: Any,
    message: dict[str, Any],
    event_time: datetime,
    latitude: float,
    longitude: float,
    stops: dict[str, dict[str, Any]],
    route_terminals: dict[str, list[str]],
    visits_collection: Any,
    alerts_collection: Any,
) -> None:
    candidates = []
    for terminal_id in route_terminals.get(message["route_id"], []):
        stop = stops.get(terminal_id)
        if not stop:
            continue
        distance = _haversine_m(
            latitude, longitude, float(stop["latitude"]), float(stop["longitude"])
        )
        if distance <= int(stop.get("geofence_radius_m", 50)):
            candidates.append((distance, terminal_id))
    terminal_id = min(candidates)[1] if candidates else None

    cursor.execute(
        "SELECT terminal_id,visit_id,is_inside FROM streaming.terminal_presence WHERE bus_id=%s FOR UPDATE",
        (message["bus_id"],),
    )
    previous = cursor.fetchone()
    if previous and previous[2]:
        previous_terminal_id, previous_visit_id, _ = previous
        previous_stop = stops[previous_terminal_id]
        distance_from_previous = _haversine_m(
            latitude,
            longitude,
            float(previous_stop["latitude"]),
            float(previous_stop["longitude"]),
        )
        if distance_from_previous > 60:
            cursor.execute(
                "UPDATE streaming.terminal_visits SET actual_departure_at=%s WHERE visit_id=%s AND NOT is_missed AND actual_departure_at IS NULL",
                (event_time, previous_visit_id),
            )
            visits_collection.update_one(
                {"visit_id": previous_visit_id, "is_missed": False},
                {"$set": {"actual_departure_at": event_time}},
            )
            cursor.execute(
                "UPDATE streaming.terminal_presence SET is_inside=FALSE WHERE bus_id=%s",
                (message["bus_id"],),
            )
            previous = (previous_terminal_id, previous_visit_id, False)
        elif terminal_id is None or terminal_id == previous_terminal_id:
            return

    if terminal_id is None:
        return
    if previous and previous[2] and previous[0] == terminal_id:
        return

    matching_visits = [
        scheduled
        for scheduled in message.get("scheduled_visits") or []
        if scheduled["terminal_id"] == terminal_id
    ]
    if not matching_visits:
        return
    scheduled = min(
        matching_visits,
        key=lambda item: abs(
            (event_time - _parse_timestamp(item["scheduled_arrival_at"])).total_seconds()
        ),
    )
    visit_id = scheduled["visit_id"]
    cursor.execute(
        "SELECT is_missed FROM streaming.terminal_visits WHERE visit_id=%s",
        (visit_id,),
    )
    if cursor.fetchone() is not None:
        cursor.execute(
            """INSERT INTO streaming.terminal_presence (bus_id,terminal_id,visit_id,is_inside)
            VALUES (%s,%s,%s,TRUE) ON CONFLICT (bus_id) DO UPDATE SET
            terminal_id=EXCLUDED.terminal_id,visit_id=EXCLUDED.visit_id,is_inside=TRUE""",
            (message["bus_id"], terminal_id, visit_id),
        )
        return

    scheduled_at = _parse_timestamp(scheduled["scheduled_arrival_at"])
    visit = {
        "visit_id": visit_id,
        "run_id": message["run_id"],
        "bus_id": message["bus_id"],
        "route_id": message["route_id"],
        "terminal_id": terminal_id,
        "scheduled_arrival_at": scheduled_at,
        "actual_arrival_at": event_time,
        "actual_departure_at": None,
        "event_timestamp": event_time,
        "is_missed": False,
        "source_message_id": message["message_id"],
    }
    cursor.execute(
        """INSERT INTO streaming.terminal_visits
        (visit_id,run_id,bus_id,route_id,terminal_id,scheduled_arrival_at,
         actual_arrival_at,actual_departure_at,event_timestamp,is_missed,source_message_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,NULL,%s,FALSE,%s)
        ON CONFLICT (visit_id) DO NOTHING RETURNING visit_id""",
        (
            visit_id, message["run_id"], message["bus_id"], message["route_id"],
            terminal_id, scheduled_at, event_time, event_time, message["message_id"],
        ),
    )
    created = cursor.fetchone() is not None
    if created:
        visits_collection.replace_one({"visit_id": visit_id}, visit, upsert=True)
        delay_seconds = (event_time - scheduled_at).total_seconds()
        if delay_seconds > 300:
            alert = {
                "alert_id": f"late-arrival:{visit_id}",
                "alert_type": "late_arrival",
                "run_id": message["run_id"],
                "bus_id": message["bus_id"],
                "route_id": message["route_id"],
                "terminal_id": terminal_id,
                "event_timestamp": event_time,
                "source_message_id": message["message_id"],
                "details": {"visit_id": visit_id, "delay_seconds": round(delay_seconds)},
            }
            cursor.execute(
                """INSERT INTO streaming.alerts
                (alert_id,alert_type,bus_id,route_id,event_timestamp,message_id,
                 details,run_id,terminal_id,source_message_id)
                VALUES (%s,'late_arrival',%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (alert_id) DO NOTHING""",
                (
                    alert["alert_id"], message["bus_id"], message["route_id"],
                    event_time, message["message_id"], Jsonb(alert["details"]),
                    message["run_id"], terminal_id, message["message_id"],
                ),
            )
            alerts_collection.replace_one(
                {"alert_id": alert["alert_id"]}, alert, upsert=True
            )
    cursor.execute(
        """INSERT INTO streaming.terminal_presence (bus_id,terminal_id,visit_id,is_inside)
        VALUES (%s,%s,%s,TRUE) ON CONFLICT (bus_id) DO UPDATE SET
        terminal_id=EXCLUDED.terminal_id,visit_id=EXCLUDED.visit_id,is_inside=TRUE""",
        (message["bus_id"], terminal_id, visit_id),
    )


def _persist_batch(
    rows: list[dict[str, Any]], route_vertices: dict[str, list[tuple[float, float]]]
) -> None:
    if not rows:
        return
    mongo, postgres = _database_connections()
    database = mongo[os.getenv("MONGO_DATABASE", "pid")]
    collection = database[os.getenv("MONGO_COLLECTION", "raw_telemetry")]
    visits_collection = database["stop_visits"]
    alerts_collection = database["alerts"]
    stops, route_terminals = _terminal_metadata()
    try:
        collection.create_index(
            [("kafka_partition", 1), ("kafka_offset", 1)],
            unique=True,
            sparse=True,
            name="uq_raw_kafka_record",
        )
        with postgres.cursor() as cursor:
            _ensure_stream_schema(cursor)
            for source_record in rows:
                message = json.loads(source_record["value"])
                received_at = datetime.now(timezone.utc)
                event_time = datetime.fromisoformat(
                    message["timestamp"].replace("Z", "+00:00")
                ).astimezone(timezone.utc)
                data = message["data"]
                flags = list(message.get("quality_flags") or [])
                lat, lon = data.get("lat"), data.get("lon")
                valid_coordinates = (
                    isinstance(lat, (int, float))
                    and isinstance(lon, (int, float))
                    and -90 <= lat <= 90
                    and -180 <= lon <= 180
                    and not (lat == 0 and lon == 0)
                )
                if not valid_coordinates and "missing_coordinates" not in flags:
                    flags.append("missing_coordinates")

                # The raw collection intentionally retains repeated deliveries.
                try:
                    collection.insert_one(
                        {
                            "message_id": message["message_id"],
                            "bus_id": message["bus_id"],
                            "event_timestamp": event_time,
                            "received_at": received_at,
                            "kafka_partition": source_record["partition"],
                            "kafka_offset": source_record["offset"],
                            "payload": message,
                        }
                    )
                except DuplicateKeyError:
                    # A Spark retry must not manufacture a dirty-data duplicate;
                    # separate Kafka offsets with the same message ID are retained.
                    pass

                cursor.execute(
                    """INSERT INTO streaming.telemetry_events
                    (message_id, bus_id, route_id, event_timestamp, received_at,
                     latitude, longitude, speed_kmh, heading, occupancy,
                     quality_flags, realtime_eligible)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,FALSE)
                    ON CONFLICT (message_id) DO NOTHING RETURNING message_id""",
                    (
                        message["message_id"], message["bus_id"], message["route_id"],
                        event_time, received_at, lat if valid_coordinates else None,
                        lon if valid_coordinates else None, data["speed_kmh"],
                        data.get("heading"), data["occupancy"], Jsonb(flags),
                    ),
                )
                if cursor.fetchone() is None:
                    continue

                cursor.execute(
                    "SELECT event_timestamp, latitude, longitude FROM streaming.current_positions WHERE bus_id=%s",
                    (message["bus_id"],),
                )
                previous = cursor.fetchone()
                eligible = (
                    valid_coordinates
                    and "late_or_out_of_order" not in flags
                    and "gps_jump" not in flags
                )
                if previous:
                    previous_time, previous_lat, previous_lon = previous
                    elapsed = (event_time - previous_time).total_seconds()
                    if elapsed <= 0:
                        eligible = False
                        if "late_or_out_of_order" not in flags:
                            flags.append("late_or_out_of_order")
                    elif valid_coordinates:
                        speed = _haversine_m(previous_lat, previous_lon, lat, lon) / elapsed * 3.6
                        if speed > 60:
                            eligible = False
                            if "gps_jump" not in flags:
                                flags.append("gps_jump")
                cursor.execute(
                    "UPDATE streaming.telemetry_events SET quality_flags=%s,realtime_eligible=%s WHERE message_id=%s",
                    (Jsonb(flags), eligible, message["message_id"]),
                )
                if not eligible:
                    _save_missed_visits(
                        cursor, message, event_time, visits_collection, alerts_collection
                    )
                    continue

                _save_missed_visits(
                    cursor, message, event_time, visits_collection, alerts_collection
                )

                cursor.execute(
                    """INSERT INTO streaming.current_positions
                    (bus_id,message_id,route_id,event_timestamp,latitude,longitude,
                     speed_kmh,heading,occupancy,status)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (bus_id) DO UPDATE SET
                    message_id=EXCLUDED.message_id, route_id=EXCLUDED.route_id,
                    event_timestamp=EXCLUDED.event_timestamp,latitude=EXCLUDED.latitude,
                    longitude=EXCLUDED.longitude,speed_kmh=EXCLUDED.speed_kmh,
                    heading=EXCLUDED.heading,occupancy=EXCLUDED.occupancy,
                    status=EXCLUDED.status
                    WHERE streaming.current_positions.event_timestamp < EXCLUDED.event_timestamp""",
                    (
                        message["bus_id"], message["message_id"], message["route_id"],
                        event_time, lat, lon, data["speed_kmh"], data.get("heading"),
                        data["occupancy"], "moving" if data["speed_kmh"] > 1 else "stopped",
                    ),
                )

                _save_terminal_transition(
                    cursor, message, event_time, lat, lon, stops, route_terminals,
                    visits_collection, alerts_collection,
                )

                vertices = route_vertices.get(message["route_id"], [])
                deviation_distance = min(
                    (_haversine_m(lat, lon, point[0], point[1]) for point in vertices),
                    default=0,
                )
                cursor.execute(
                    "SELECT outside_count,inside_count,is_deviating FROM streaming.bus_deviation_state WHERE bus_id=%s FOR UPDATE",
                    (message["bus_id"],),
                )
                state = cursor.fetchone() or (0, 0, False)
                outside_count, inside_count, is_deviating = state
                if deviation_distance > 200:
                    outside_count += 1
                    inside_count = 0
                    if outside_count >= 2 and not is_deviating:
                        alert_id = str(uuid4())
                        alert = {
                            "alert_id": alert_id,
                            "alert_type": "route_deviation",
                            "run_id": message["run_id"],
                            "bus_id": message["bus_id"],
                            "route_id": message["route_id"],
                            "terminal_id": None,
                            "event_timestamp": event_time,
                            "source_message_id": message["message_id"],
                            "details": {"distance_m": round(deviation_distance, 1)},
                        }
                        cursor.execute(
                            """INSERT INTO streaming.alerts
                            (alert_id,alert_type,bus_id,route_id,event_timestamp,message_id,details,run_id,terminal_id,source_message_id)
                            VALUES (%s,'route_deviation',%s,%s,%s,%s,%s,%s,NULL,%s)
                            ON CONFLICT (alert_id) DO NOTHING""",
                            (alert_id, message["bus_id"], message["route_id"], event_time,
                             message["message_id"], Jsonb(alert["details"]), message["run_id"],
                             message["message_id"]),
                        )
                        alerts_collection.replace_one(
                            {"alert_id": alert_id}, alert, upsert=True
                        )
                        is_deviating = True
                else:
                    inside_count += 1
                    outside_count = 0
                    if inside_count >= 2:
                        is_deviating = False
                cursor.execute(
                    """INSERT INTO streaming.bus_deviation_state VALUES (%s,%s,%s,%s,%s)
                    ON CONFLICT (bus_id) DO UPDATE SET route_id=EXCLUDED.route_id,
                    outside_count=EXCLUDED.outside_count,inside_count=EXCLUDED.inside_count,
                    is_deviating=EXCLUDED.is_deviating""",
                    (message["bus_id"], message["route_id"], outside_count, inside_count, is_deviating),
                )

        postgres.commit()
    except Exception:
        postgres.rollback()
        raise
    finally:
        postgres.close()
        mongo.close()


def _persist_kpis(batch: Any, window_minutes: int) -> None:
    rows = batch.collect()
    if not rows:
        return
    _, postgres = _database_connections()
    try:
        with postgres.cursor() as cursor:
            _ensure_stream_schema(cursor)
            for row in rows:
                cursor.execute(
                    """INSERT INTO streaming.kpi_windows
                    (window_start,window_minutes,route_id,average_speed_kmh,moving_count,stopped_count)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (window_start,window_minutes,route_id) DO UPDATE SET
                    average_speed_kmh=EXCLUDED.average_speed_kmh,
                    moving_count=EXCLUDED.moving_count,stopped_count=EXCLUDED.stopped_count""",
                    (row.window_start, window_minutes, row.route_id,
                     row.average_speed_kmh, row.moving_count, row.stopped_count),
                )
        postgres.commit()
    finally:
        postgres.close()


def main() -> None:
    spark = SparkSession.builder.appName("PID-C-05-live-fleet").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "bus-telemetry"))
        .option("startingOffsets", "earliest")
        .load()
    )
    decoded = kafka.select(
        col("value").cast("string").alias("raw_json"),
        col("partition").alias("partition"),
        col("offset").alias("offset"),
        from_json(col("value").cast("string"), MESSAGE_SCHEMA).alias("message"),
    )
    flattened = decoded.select(
        col("message.message_id").alias("message_id"),
        col("message.bus_id").alias("bus_id"),
        col("message.route_id").alias("route_id"),
        to_timestamp(col("message.timestamp")).alias("event_time"),
        col("message.data.lat").alias("latitude"),
        col("message.data.lon").alias("longitude"),
        col("message.data.speed_kmh").alias("speed_kmh"),
        col("message.quality_flags"),
    )
    route_vertices = _route_vertices()
    raw_query = (
        decoded.select(
            col("raw_json").alias("value"), col("partition"), col("offset")
        )
        .writeStream.foreachBatch(
            lambda frame, _: _persist_batch(
                [row.asDict() for row in frame.collect()], route_vertices
            )
        )
        .option("checkpointLocation", "/opt/spark/checkpoints/raw")
        .trigger(processingTime="5 seconds")
        .start()
    )
    eligible = flattened.where(
        col("latitude").isNotNull()
        & col("longitude").isNotNull()
        & (col("latitude") != 0)
        & (col("longitude") != 0)
        & ~array_contains(col("quality_flags"), "gps_jump")
        & ~array_contains(col("quality_flags"), "late_or_out_of_order")
        & ~array_contains(col("quality_flags"), "missing_coordinates")
    )
    queries = [raw_query]
    for minutes in (1, 15):
        aggregate = (
            eligible.withWatermark("event_time", "2 minutes")
            .groupBy(window(col("event_time"), f"{minutes} minutes"), col("route_id"))
            .agg(
                avg("speed_kmh").alias("average_speed_kmh"),
                spark_sum(when(col("speed_kmh") > 1, 1).otherwise(0)).alias("moving_count"),
                spark_sum(when(col("speed_kmh") <= 1, 1).otherwise(0)).alias("stopped_count"),
            )
            .select(col("window.start").alias("window_start"), "route_id", "average_speed_kmh", "moving_count", "stopped_count")
        )
        queries.append(
            aggregate.writeStream.outputMode("update")
            .foreachBatch(lambda frame, _, m=minutes: _persist_kpis(frame, m))
            .option("checkpointLocation", f"/opt/spark/checkpoints/kpi-{minutes}")
            .trigger(processingTime="10 seconds")
            .start()
        )
    spark.streams.awaitAnyTermination()
    for query in queries:
        query.stop()


if __name__ == "__main__":
    main()
