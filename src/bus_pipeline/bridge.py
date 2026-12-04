"""Forward simulator messages from MQTT into the Kafka telemetry topic."""

from __future__ import annotations

import json
import os
import time

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import KafkaError


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    deadline = time.monotonic() + 120
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(
                    value, separators=(",", ":")
                ).encode("utf-8"),
                acks="all",
                retries=5,
            )
        except KafkaError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Kafka unavailable at {bootstrap_servers}")
            time.sleep(1)


def main() -> None:
    producer = create_producer(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    kafka_topic = os.getenv("KAFKA_TOPIC", "bus-telemetry")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pidc05-mqtt-kafka")

    def on_connect(
        mqtt_client: mqtt.Client,
        _: object,
        __: dict[str, object],
        reason_code: object,
        ___: object,
    ) -> None:
        if reason_code == 0:
            mqtt_client.subscribe(os.getenv("MQTT_TOPIC", "buses/+/telemetry"), qos=1)

    def on_message(
        _: mqtt.Client, __: object, message: mqtt.MQTTMessage
    ) -> None:
        try:
            value = json.loads(message.payload.decode("utf-8"))
            bus_id = value["bus_id"]
            producer.send(kafka_topic, key=bus_id, value=value).get(timeout=15)
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TimeoutError) as error:
            print(f"Rejected MQTT telemetry: {error}", flush=True)

    client.on_connect = on_connect
    client.on_message = on_message
    mqtt_host = os.getenv("MQTT_HOST", "mqtt")
    deadline = time.monotonic() + 120
    while True:
        try:
            client.connect(mqtt_host, int(os.getenv("MQTT_PORT", "1883")), 60)
            break
        except OSError:
            if time.monotonic() >= deadline:
                producer.close()
                raise TimeoutError(f"MQTT unavailable at {mqtt_host}")
            time.sleep(1)
    try:
        client.loop_forever()
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
