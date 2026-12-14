#!/usr/bin/env python3
"""Generate sample telemetry that mimics a firmware rollout, including bad data."""

import argparse
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

DEFAULT_START = "2026-12-01"


def event(i: int, start: datetime, rng: random.Random) -> str:
    device = f"sensor-00{rng.randint(1, 3)}"
    time = (start + timedelta(seconds=i)).isoformat()
    temperature = round(rng.uniform(18, 35), 2)
    if i % 97 == 13:
        return '{"device_id": "sensor-001", "temp":'  # truncated JSON
    if i % 89 == 7:
        body = {"schema_version": 1, "temp": temperature, "ts": time}
        return json.dumps(body)  # no device id
    if i % 53 == 5:
        body = {"schema_version": 1, "device_id": device, "ts": time}
        return json.dumps(body | {"temp": 999, "battery": 50})  # out of range
    if i < 400:  # firmware 1.x
        body = {"schema_version": 1, "device_id": device, "ts": time}
        return json.dumps(body | {"temp": temperature, "battery": rng.randint(20, 100)})
    if i < 800:  # firmware 2.x: nested, camelCase
        return json.dumps(
            {
                "schemaVersion": 2,
                "deviceId": device,
                "eventTime": time,
                "readings": {"temperatureC": temperature, "humidity": "55.5"},
                "power": {"batteryPct": rng.randint(20, 100)},
                "fw": "2.0.1",
            }
        )
    # firmware 3.x: not registered yet, with a new field
    return json.dumps(
        {
            "schema_version": 3,
            "device_id": device,
            "event_time": time,
            "temperature": temperature,
            "vibration_mm_s": round(rng.uniform(0, 5), 3),
        }
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--file", default="data/events.jsonl")
    parser.add_argument("--kafka", metavar="BOOTSTRAP", help="publish to Kafka instead")
    parser.add_argument("--topic", default="iot.telemetry")
    parser.add_argument("--start", default=DEFAULT_START, help="date of first event")
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start).replace(tzinfo=UTC)

    rng = random.Random(42)
    events = (event(i, start, rng) for i in range(args.count))
    if args.kafka:
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": args.kafka})
        for value in events:
            producer.produce(args.topic, value.encode())
            producer.poll(0)
        producer.flush()
    else:
        path = Path(args.file)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a") as handle:
            handle.writelines(f"{value}\n" for value in events)
    print(f"produced {args.count} events")


if __name__ == "__main__":
    main()
