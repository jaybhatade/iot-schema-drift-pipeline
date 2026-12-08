import argparse
import json

from confluent_kafka import Producer

from . import DEFAULT_BROKER, DEFAULT_TOPIC


def sample_records(stage: str):
    if stage in ("all", "v1"):
        yield {
            "schema_version": 1,
            "device_id": " sensor-01 ",
            "event_time": "2025-01-01T11:00:00+05:30",
            "temperature": "24.5",
        }

    if stage in ("all", "upgrade"):
        upgraded = {
            "schema_version": 2,
            "sensor_id": "sensor-01",
            "event_time": "2025-01-01T05:31:00Z",
            "temperature_c": 24.8,
            "battery_pct": 95,
            "firmware_build": "2.1.0",
        }
        yield upgraded
        yield {**upgraded, "temperature_c": "broken"}
        yield {**upgraded, "schema_version": 99}
        yield b'{"schema_version":'
        yield {**upgraded, "event_time": "2025-01-01T05:32:00Z", "temperature_c": 25.1}


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish sample IoT readings to Kafka.")
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--stage", choices=("v1", "upgrade", "all"), default="all")
    args = parser.parse_args()
    producer = Producer({
        "bootstrap.servers": args.broker,
        "enable.idempotence": True,
        "message.timeout.ms": 15000,
    })
    errors = []

    def on_delivery(error, message):
        if error:
            errors.append(str(error))
        else:
            print(f"Published to {message.topic()}[{message.partition()}] offset {message.offset()}")

    for record in sample_records(args.stage):
        raw = record if isinstance(record, bytes) else json.dumps(record).encode("utf-8")
        producer.produce(args.topic, key="sensor-01", value=raw, on_delivery=on_delivery)
    pending = producer.flush(20)
    if pending or errors:
        raise SystemExit(f"Delivery failed with {pending} pending messages and errors {errors}")


if __name__ == "__main__":
    main()
