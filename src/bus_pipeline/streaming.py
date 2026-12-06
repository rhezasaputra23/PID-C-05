"""Read Kafka telemetry with Structured Streaming and persist the first slice."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from psycopg import Cursor
from psycopg.types.json import Jsonb
from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

if __package__:
    from .data_quality import BusQualityState, validate_telemetry_message
    from .kpi import KPI_WINDOWS_MINUTES, TelemetrySample, compute_window_kpi
    from .signature import (
        BusSchedule,
        RouteStop,
        ScheduledVisit,
        SignatureCatalog,
        SignatureResult,
        SignatureRoute,
        SignatureState,
        detect_missed_stops,
        ensure_signature_schema,
        evaluate_position,
    )
else:
    from data_quality import BusQualityState, validate_telemetry_message
    from kpi import KPI_WINDOWS_MINUTES, TelemetrySample, compute_window_kpi
    from signature import (
        BusSchedule,
        RouteStop,
        ScheduledVisit,
        SignatureCatalog,
        SignatureResult,
        SignatureRoute,
        SignatureState,
        detect_missed_stops,
        ensure_signature_schema,
        evaluate_position,
    )


def parse_event_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _safe_sort_time(value: object) -> datetime:
    if isinstance(value, str):
        try:
            parsed = parse_event_time(value)
            if parsed.tzinfo is not None:
                return parsed
        except ValueError:
            pass
    return datetime.min.replace(tzinfo=timezone.utc)


def load_signature_catalog() -> SignatureCatalog:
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
                SELECT route_id, road_geometry_json, cycle_duration_minutes
                FROM routes
                ORDER BY route_id
                """
            )
            route_rows = cursor.fetchall()
            cursor.execute(
                """
                SELECT route_stops.route_id, route_stops.stop_id,
                       stops.stop_name, stops.latitude, stops.longitude,
                       route_stops.stop_sequence,
                       route_stops.travel_minutes_from_previous
                FROM route_stops
                JOIN stops ON stops.stop_id = route_stops.stop_id
                ORDER BY route_stops.route_id, route_stops.stop_sequence
                """
            )
            stop_rows = cursor.fetchall()
            cursor.execute(
                """
                SELECT bus_id, route_id,
                       TIME_TO_SEC(first_departure_time) AS first_departure_seconds,
                       TIME_TO_SEC(service_end_time) AS service_end_seconds,
                       repeat_interval_minutes
                FROM bus_schedules
                ORDER BY bus_id
                """
            )
            schedule_rows = cursor.fetchall()
    finally:
        connection.close()

    stops_by_route: dict[str, list[RouteStop]] = {}
    visits_by_route: dict[str, list[ScheduledVisit]] = {}
    cumulative_seconds: dict[str, int] = {}
    for row in stop_rows:
        route_id = str(row["route_id"])
        stop_id = str(row["stop_id"])
        route_stops = stops_by_route.setdefault(route_id, [])
        if all(stop.stop_id != stop_id for stop in route_stops):
            route_stops.append(
                RouteStop(
                    stop_id=stop_id,
                    name=str(row["stop_name"]),
                    latitude=float(row["latitude"]),
                    longitude=float(row["longitude"]),
                )
            )
        offset = cumulative_seconds.get(route_id, 0) + int(
            row["travel_minutes_from_previous"]
        ) * 60
        cumulative_seconds[route_id] = offset
        visits_by_route.setdefault(route_id, []).append(
            ScheduledVisit(
                stop_id=stop_id,
                sequence=int(row["stop_sequence"]),
                arrival_offset_seconds=offset,
            )
        )

    routes: dict[str, SignatureRoute] = {}
    for row in route_rows:
        route_id = str(row["route_id"])
        cycle_duration_seconds = int(row["cycle_duration_minutes"]) * 60
        if cumulative_seconds.get(route_id) != cycle_duration_seconds:
            raise RuntimeError(
                f"MySQL stop times for {route_id} do not match its route cycle"
            )
        points = tuple(
            (float(latitude), float(longitude))
            for longitude, latitude in json.loads(row["road_geometry_json"])
        )
        if len(points) < 2:
            raise RuntimeError(f"MySQL route {route_id} has no usable geometry")
        routes[route_id] = SignatureRoute(
            route_id=route_id,
            geometry=points,
            cycle_duration_seconds=cycle_duration_seconds,
            visits=tuple(visits_by_route.get(route_id, ())),
        )

    schedules = {
        str(row["bus_id"]): BusSchedule(
            bus_id=str(row["bus_id"]),
            route_id=str(row["route_id"]),
            first_departure_seconds=int(row["first_departure_seconds"]),
            service_end_seconds=int(row["service_end_seconds"]),
            repeat_interval_seconds=int(row["repeat_interval_minutes"]) * 60,
        )
        for row in schedule_rows
    }
    if set(routes) != {"MLG-01", "MLG-02"}:
        raise RuntimeError("MySQL must define both Trans Jatim Malang routes")
    if len(schedules) != 20:
        raise RuntimeError("MySQL must define schedules for all 20 buses")
    if set(stops_by_route) != set(routes):
        raise RuntimeError("MySQL route stops must cover both master routes")
    if any(schedule.route_id not in routes for schedule in schedules.values()):
        raise RuntimeError("MySQL bus schedules reference an unknown route")
    if any(
        sum(schedule.route_id == route_id for schedule in schedules.values()) != 10
        for route_id in routes
    ):
        raise RuntimeError("Each MySQL route must schedule ten buses")
    if any(
        schedule.repeat_interval_seconds
        < routes[schedule.route_id].cycle_duration_seconds
        for schedule in schedules.values()
    ):
        raise RuntimeError("MySQL bus schedules overlap their route cycle")

    return SignatureCatalog(
        routes=routes,
        stops_by_route={
            route_id: tuple(stops) for route_id, stops in stops_by_route.items()
        },
        schedules=schedules,
    )


def persist_batch(
    rows: list[str],
    catalog: SignatureCatalog,
    reference_time: datetime | None = None,
) -> None:
    messages = [json.loads(row) for row in rows]
    if not messages:
        return
    effective_reference_time = reference_time or datetime.now(timezone.utc)
    messages.sort(
        key=lambda message: (
            str(message.get("vehicle_id", "")),
            _safe_sort_time(message.get("timestamp")),
        )
    )

    mongo = MongoClient(
        host=os.getenv("MONGO_HOST", "localhost"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username=os.getenv("MONGO_INITDB_ROOT_USERNAME", "pid"),
        password=os.getenv("MONGO_INITDB_ROOT_PASSWORD", "change-me"),
        authSource="admin",
        serverSelectionTimeoutMS=10_000,
    )
    postgres = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=10,
    )
    try:
        collection = mongo[os.getenv("MONGO_DATABASE", "pid")][
            os.getenv("MONGO_COLLECTION", "telemetry")
        ]
        operations = [
            ReplaceOne({"message_id": message["message_id"]}, message, upsert=True)
            for message in messages
        ]
        collection.bulk_write(operations, ordered=True)

        latest_valid_time: datetime | None = None
        with postgres.cursor() as cursor:
            for message in messages:
                bus_id = str(message["vehicle_id"])
                message_id = str(message["message_id"])
                cursor.execute(
                    """
                    INSERT INTO seen_telemetry_messages (message_id, bus_id)
                    VALUES (%s, %s)
                    ON CONFLICT (message_id) DO NOTHING
                    RETURNING message_id
                    """,
                    (message_id, bus_id),
                )
                is_duplicate = cursor.fetchone() is None

                state, quality_state = _load_signature_state(cursor, bus_id)
                validation = validate_telemetry_message(
                    message,
                    quality_state,
                    is_duplicate=is_duplicate,
                    reference_time=effective_reference_time,
                )
                if not validation.is_valid:
                    if validation.dirty_type is not None:
                        _record_data_quality_detection(
                            cursor,
                            validation.dirty_type,
                            validation.disposition,
                        )
                    continue

                data = message["data"]
                event_time = parse_event_time(message["timestamp"])
                speed_kmh = float(data["speed_kmh"])
                if latest_valid_time is None or event_time > latest_valid_time:
                    latest_valid_time = event_time

                cursor.execute(
                    """
                    INSERT INTO current_positions (
                        bus_id, message_id, device_id, route_id, event_time,
                        latitude, longitude, speed_kmh, heading,
                        passengers_in, passengers_out, occupancy, raw_payload
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (bus_id) DO UPDATE SET
                        message_id = EXCLUDED.message_id,
                        device_id = EXCLUDED.device_id,
                        route_id = EXCLUDED.route_id,
                        event_time = EXCLUDED.event_time,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude,
                        speed_kmh = EXCLUDED.speed_kmh,
                        heading = EXCLUDED.heading,
                        passengers_in = EXCLUDED.passengers_in,
                        passengers_out = EXCLUDED.passengers_out,
                        occupancy = EXCLUDED.occupancy,
                        raw_payload = EXCLUDED.raw_payload,
                        updated_at = NOW()
                    WHERE current_positions.event_time <= EXCLUDED.event_time
                    """,
                    (
                        bus_id,
                        message_id,
                        message["device_id"],
                        message["route_id"],
                        event_time,
                        float(data["lat"]),
                        float(data["lon"]),
                        speed_kmh,
                        float(data["heading"]),
                        int(data["passengers_in"]),
                        int(data["passengers_out"]),
                        int(data["occupancy"]),
                        Jsonb(message),
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO telemetry_kpi_samples (
                        message_id, bus_id, route_id, event_time, speed_kmh
                    ) VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (message_id) DO NOTHING
                    """,
                    (message_id, bus_id, str(message["route_id"]), event_time, speed_kmh),
                )
                result = evaluate_position(message, catalog, state)
                recorded_keys = _load_recorded_stop_keys(cursor, bus_id)
                for event in result.events:
                    if event.event_type == "arrival" and event.scheduled_time is not None:
                        recorded_keys.add((event.stop_id, event.scheduled_time))
                missed_events, missed_alerts = detect_missed_stops(
                    message_id=message_id,
                    bus_id=bus_id,
                    route_id=str(message["route_id"]),
                    event_time=event_time,
                    catalog=catalog,
                    recorded_stop_keys=recorded_keys,
                )
                if missed_events or missed_alerts:
                    result = SignatureResult(
                        state=result.state,
                        events=result.events + missed_events,
                        alerts=result.alerts + missed_alerts,
                        resolved_alerts=result.resolved_alerts,
                    )
                _persist_signature_result(cursor, result, bus_id)
                if (
                    result.state != state
                    or validation.next_state != quality_state
                ):
                    _save_signature_state(
                        cursor,
                        bus_id,
                        str(message["route_id"]),
                        result.state,
                        validation.next_state,
                    )
            if latest_valid_time is not None:
                _refresh_window_kpis(cursor, latest_valid_time)
        postgres.commit()
    finally:
        postgres.close()
        mongo.close()


def _load_recorded_stop_keys(
    cursor: Cursor[Any], bus_id: str
) -> set[tuple[str, datetime]]:
    cursor.execute(
        """
        SELECT stop_id, scheduled_time
        FROM stop_events
        WHERE bus_id = %s
          AND scheduled_time IS NOT NULL
          AND event_type IN ('arrival', 'missed')
        """,
        (bus_id,),
    )
    return {(str(row[0]), row[1]) for row in cursor.fetchall()}


def _refresh_window_kpis(cursor: Cursor[Any], reference_time: datetime) -> None:
    max_window = max(KPI_WINDOWS_MINUTES)
    cutoff = reference_time - timedelta(minutes=max_window)
    cursor.execute(
        """
        DELETE FROM telemetry_kpi_samples
        WHERE event_time < %s
        """,
        (reference_time - timedelta(hours=2),),
    )
    cursor.execute(
        """
        SELECT bus_id, route_id, event_time, speed_kmh
        FROM telemetry_kpi_samples
        WHERE event_time > %s AND event_time <= %s
        """,
        (cutoff, reference_time),
    )
    samples = [
        TelemetrySample(
            bus_id=str(row[0]),
            route_id=str(row[1]),
            event_time=row[2],
            speed_kmh=float(row[3]),
        )
        for row in cursor.fetchall()
    ]
    for window_minutes in KPI_WINDOWS_MINUTES:
        kpi = compute_window_kpi(samples, reference_time, window_minutes)
        cursor.execute(
            """
            INSERT INTO streaming_window_kpis (
                window_minutes, window_start, window_end,
                avg_speed_kmh, moving_buses, stopped_buses,
                sample_count, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (window_minutes) DO UPDATE SET
                window_start = EXCLUDED.window_start,
                window_end = EXCLUDED.window_end,
                avg_speed_kmh = EXCLUDED.avg_speed_kmh,
                moving_buses = EXCLUDED.moving_buses,
                stopped_buses = EXCLUDED.stopped_buses,
                sample_count = EXCLUDED.sample_count,
                updated_at = NOW()
            """,
            (
                kpi.window_minutes,
                kpi.window_start,
                kpi.window_end,
                kpi.avg_speed_kmh,
                kpi.moving_buses,
                kpi.stopped_buses,
                kpi.sample_count,
            ),
        )


def _load_signature_state(
    cursor: Cursor[Any], bus_id: str
) -> tuple[SignatureState, BusQualityState]:
    cursor.execute(
        """
        SELECT initialized, active_stop_id, last_reading_time,
               deviation_readings, deviation_active,
               last_valid_time, last_valid_latitude, last_valid_longitude
        FROM signature_state
        WHERE bus_id = %s
        FOR UPDATE
        """,
        (bus_id,),
    )
    row = cursor.fetchone()
    if row is None:
        return SignatureState(), BusQualityState()
    return (
        SignatureState(
            initialized=bool(row[0]),
            active_stop_id=row[1],
            last_reading_time=row[2],
            deviation_readings=int(row[3]),
            deviation_active=bool(row[4]),
        ),
        BusQualityState(
            last_valid_time=row[5],
            last_valid_lat=float(row[6]) if row[6] is not None else None,
            last_valid_lon=float(row[7]) if row[7] is not None else None,
        ),
    )


def _record_data_quality_detection(
    cursor: Cursor[Any], dirty_type: str, disposition: str
) -> None:
    cursor.execute(
        """
        INSERT INTO data_quality_counts (
            dirty_type, disposition, detected_count, handled_count, updated_at
        ) VALUES (%s, %s, 1, 1, NOW())
        ON CONFLICT (dirty_type) DO UPDATE SET
            disposition = EXCLUDED.disposition,
            detected_count = data_quality_counts.detected_count + 1,
            handled_count = data_quality_counts.handled_count + 1,
            updated_at = NOW()
        """,
        (dirty_type, disposition),
    )


def _persist_signature_result(
    cursor: Cursor[Any], result: SignatureResult, bus_id: str
) -> None:
    for event in result.events:
        cursor.execute(
            """
            INSERT INTO stop_events (
                message_id, bus_id, route_id, stop_id, stop_name,
                event_type, event_time, scheduled_time, delay_seconds,
                latitude, longitude
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (message_id, stop_id, event_type) DO NOTHING
            """,
            (
                event.message_id,
                event.bus_id,
                event.route_id,
                event.stop_id,
                event.stop_name,
                event.event_type,
                event.event_time,
                event.scheduled_time,
                event.delay_seconds,
                event.latitude,
                event.longitude,
            ),
        )
    for alert in result.alerts:
        cursor.execute(
            """
            INSERT INTO signature_alerts (
                alert_key, message_id, bus_id, route_id, alert_type,
                event_time, stop_id, observed_value, threshold_value, details
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                alert.alert_key,
                alert.message_id,
                alert.bus_id,
                alert.route_id,
                alert.alert_type,
                alert.event_time,
                alert.stop_id,
                alert.observed_value,
                alert.threshold_value,
                Jsonb(dict(alert.details)),
            ),
        )
    if "route_deviation" in result.resolved_alerts:
        cursor.execute(
            """
            UPDATE signature_alerts
            SET resolved_at = %s
            WHERE bus_id = %s
              AND alert_type = 'route_deviation'
              AND resolved_at IS NULL
            """,
            (result.state.last_reading_time, bus_id),
        )


def _save_signature_state(
    cursor: Cursor[Any],
    bus_id: str,
    route_id: str,
    state: SignatureState,
    quality_state: BusQualityState,
) -> None:
    cursor.execute(
        """
        INSERT INTO signature_state (
            bus_id, route_id, initialized, active_stop_id, last_reading_time,
            deviation_readings, deviation_active,
            last_valid_time, last_valid_latitude, last_valid_longitude,
            updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (bus_id) DO UPDATE SET
            route_id = EXCLUDED.route_id,
            initialized = EXCLUDED.initialized,
            active_stop_id = EXCLUDED.active_stop_id,
            last_reading_time = EXCLUDED.last_reading_time,
            deviation_readings = EXCLUDED.deviation_readings,
            deviation_active = EXCLUDED.deviation_active,
            last_valid_time = EXCLUDED.last_valid_time,
            last_valid_latitude = EXCLUDED.last_valid_latitude,
            last_valid_longitude = EXCLUDED.last_valid_longitude,
            updated_at = NOW()
        """,
        (
            bus_id,
            route_id,
            state.initialized,
            state.active_stop_id,
            state.last_reading_time,
            state.deviation_readings,
            state.deviation_active,
            quality_state.last_valid_time,
            quality_state.last_valid_lat,
            quality_state.last_valid_lon,
        ),
    )


def main() -> None:
    catalog = load_signature_catalog()
    spark = (
        SparkSession.builder.appName("PID-C-05-live-bus-position")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pid"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me"),
        connect_timeout=10,
    ) as connection:
        ensure_signature_schema(connection)

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "bus-telemetry"))
        .option("startingOffsets", "earliest")
        .load()
    )
    messages = source.selectExpr("CAST(value AS STRING) AS message")

    def write_batch(batch, batch_id: int) -> None:
        rows = [row.message for row in batch.select(col("message")).collect()]
        persist_batch(rows, catalog)

    query = (
        messages.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", "/tmp/pid-c05-spark-checkpoint")
        .trigger(processingTime="2 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
