import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TopicPartition

from . import DEFAULT_BROKER, DEFAULT_DATABASE, DEFAULT_TOPIC
from .telemetry import RejectedEvent, SchemaRegistry
from .warehouse import open_warehouse, write_batch


def log(event: str, **fields) -> None:
    timestamp = datetime.now(timezone.utc).isoformat()
    print(json.dumps({"event": event, "timestamp": timestamp, **fields}), flush=True)


def consume_batches(consumer, warehouse, registry, batch_size: int, flush_seconds: float):
    seen_versions = set()
    processed_total = rejected_total = 0
    while True:
        messages = consumer.consume(num_messages=batch_size, timeout=flush_seconds)
        if not messages:
            continue

        readings = []
        rejections = []
        versions = set()
        next_offsets = {}
        for message in messages:
            if message.error():
                raise KafkaException(message.error())
            topic = message.topic()
            partition = message.partition()
            offset = message.offset()
            raw = message.value()
            received_at = datetime.now(timezone.utc)
            try:
                item = registry.normalize(raw)
            except RejectedEvent as error:
                version = str(error.version) if error.version is not None else None
                rejections.append((
                    topic, partition, offset, version, error.code, str(error), raw, received_at
                ))
                if error.version in registry.validators:
                    versions.add(error.version)
            else:
                readings.append((
                    topic, partition, offset, item.schema_version, item.sensor_id,
                    item.event_time_utc, item.temperature_c, item.battery_pct, received_at
                ))
                versions.add(item.schema_version)
            next_offsets[topic, partition] = offset + 1

        write_batch(warehouse, readings, rejections)
        for version in sorted(versions - seen_versions):
            log("schema_version_seen", schema_version=version)
        seen_versions.update(versions)
        for topic, partition, offset, version, code, reason, _, _ in rejections:
            log(
                "data_quality_alert", level="warning", topic=topic, partition=partition,
                offset=offset, schema_version=version, code=code, reason=reason,
            )

        committed = consumer.commit(
            offsets=[
                TopicPartition(topic, partition, offset)
                for (topic, partition), offset in next_offsets.items()
            ],
            asynchronous=False,
        )
        for partition in committed:
            if partition.error:
                raise KafkaException(partition.error)

        processed_total += len(messages)
        rejected_total += len(rejections)
        log(
            "batch_flushed", valid=len(readings), rejected=len(rejections),
            processed_total=processed_total, rejected_total=rejected_total,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream Kafka telemetry into DuckDB.")
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--group", default="iot-warehouse")
    parser.add_argument("--database", type=Path, default=Path(DEFAULT_DATABASE))
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--flush-seconds", type=float, default=2)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 1_000_000:
        parser.error("--batch-size must be between 1 and 1000000")
    if not 0 < args.flush_seconds <= 60:
        parser.error("--flush-seconds must be greater than zero and at most 60")

    registry = SchemaRegistry()
    with open_warehouse(args.database) as warehouse:
        consumer = Consumer({
            "bootstrap.servers": args.broker,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })
        try:
            consumer.subscribe([args.topic])
            log("consumer_started", topic=args.topic, group=args.group)
            consume_batches(consumer, warehouse, registry, args.batch_size, args.flush_seconds)
        except KeyboardInterrupt:
            log("consumer_stopped")
        except Exception as error:
            log("consumer_failed", level="error", reason=str(error))
            raise
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
