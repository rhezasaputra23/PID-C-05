"""Publish the deterministic clean bus message used by the first slice."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt


def sample_message() -> dict[str, object]:
    return {
        "message_id": "smoke-bus-001",
        "device_id": "GPS-001",
        "device_type": "telematics",
        "vehicle_id": "BUS-001",
        "route_id": "MLG-01",
        "timestamp": datetime(2026, 11, 27, 8, 0, tzinfo=timezone.utc).isoformat(),
        "data": {
            "lat": -7.9666,
            "lon": 112.6326,
            "speed_kmh": 24.0,
            "heading": 90.0,
            "passengers_in": 3,
            "passengers_out": 0,
            "occupancy": 3,
        },
    }


def connect(client: mqtt.Client, host: str, port: int) -> None:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            client.connect(host, port, keepalive=30)
            return
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Could not connect to MQTT broker at {host}:{port}")


def main() -> None:
    host = os.getenv("MQTT_HOST", "localhost")
    port = int(os.getenv("MQTT_PORT", "1883"))
    topic = f"buses/{sample_message()['vehicle_id']}/telemetry"
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="pid-c05-clean-simulator",
    )
    connect(client, host, port)
    client.loop_start()
    try:
        result = client.publish(
            topic,
            json.dumps(sample_message(), separators=(",", ":")),
            qos=1,
            retain=True,
        )
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed with result {result.rc}")
        result.wait_for_publish(timeout=15)
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
