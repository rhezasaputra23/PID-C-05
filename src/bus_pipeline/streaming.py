"""Read Kafka telemetry with Structured Streaming and persist the first slice."""

from __future__ import annotations

import json
import os
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb
from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def parse_event_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def persist_batch(rows: list[str]) -> None:
    messages = [json.loads(row) for row in rows]
    if not messages:
        return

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

        with postgres.cursor() as cursor:
            for message in messages:
                data = message["data"]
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
                        message["vehicle_id"],
                        message["message_id"],
                        message["device_id"],
                        message["route_id"],
                        parse_event_time(message["timestamp"]),
                        float(data["lat"]),
                        float(data["lon"]),
                        float(data["speed_kmh"]),
                        float(data["heading"]),
                        int(data["passengers_in"]),
                        int(data["passengers_out"]),
                        int(data["occupancy"]),
                        Jsonb(message),
                    ),
                )
        postgres.commit()
    finally:
        postgres.close()
        mongo.close()


def main() -> None:
    spark = (
        SparkSession.builder.appName("PID-C-05-live-bus-position")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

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
        persist_batch(rows)

    query = (
        messages.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", "/tmp/pid-c05-spark-checkpoint")
        .trigger(processingTime="2 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
