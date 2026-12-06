"""Forward bus telemetry from MQTT to Kafka."""

from __future__ import annotations

import json
import os
import time

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                key_serializer=lambda value: value.encode("utf-8"),
                value_serializer=lambda value: json.dumps(
                    value, separators=(",", ":")
                ).encode("utf-8"),
                acks="all",
                retries=5,
            )
        except NoBrokersAvailable:
            time.sleep(1)
    raise TimeoutError(f"Could not connect to Kafka at {bootstrap_servers}")


def main() -> None:
    mqtt_host = os.getenv("MQTT_HOST", "localhost")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_topic = os.getenv("MQTT_TOPIC", "buses/+/telemetry")
    kafka_topic = os.getenv("KAFKA_TOPIC", "bus-telemetry")
    producer = create_producer(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))

    def on_connect(
        client: mqtt.Client,
        userdata: object,
        flags: dict[str, object],
        reason_code: object,
        properties: object,
    ) -> None:
        if reason_code == 0:
            client.subscribe(mqtt_topic, qos=1)

    def on_message(client: mqtt.Client, userdata: object, message: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(message.payload.decode("utf-8"))
            vehicle_id = str(payload["vehicle_id"])
            producer.send(kafka_topic, key=vehicle_id, value=payload).get(timeout=15)
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TimeoutError) as error:
            print(f"Discarded invalid MQTT telemetry: {error}", flush=True)

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="pid-c05-mqtt-kafka-bridge",
    )
    client.on_connect = on_connect
    client.on_message = on_message
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            client.connect(mqtt_host, mqtt_port, keepalive=30)
            break
        except OSError:
            time.sleep(1)
    else:
        producer.close()
        raise TimeoutError(f"Could not connect to MQTT broker at {mqtt_host}:{mqtt_port}")

    try:
        client.loop_forever()
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
