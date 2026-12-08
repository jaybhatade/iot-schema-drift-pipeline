import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import duckdb

from iot_pipeline.consumer import consume_batches
from iot_pipeline.producer import sample_records
from iot_pipeline.telemetry import RejectedEvent, SchemaRegistry
from iot_pipeline.warehouse import open_warehouse, write_batch


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.registry = SchemaRegistry()
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.warehouse = open_warehouse(Path(temp_dir.name) / "test.duckdb")
        self.addCleanup(self.warehouse.close)

    def test_normalization_and_quality_checks(self):
        old, new, *_ = sample_records("all")
        v1 = self.registry.normalize(json.dumps(old).encode())
        v2 = self.registry.normalize(json.dumps(new).encode())
        self.assertEqual(v1.sensor_id, v2.sensor_id)
        self.assertEqual(v1.event_time_utc, datetime(2025, 1, 1, 5, 30, tzinfo=timezone.utc))
        self.assertEqual(v1.temperature_c, 24.5)
        self.assertIsNone(v1.battery_pct)
        self.assertEqual(v2.battery_pct, 95)

        for change, code in (
            ({"battery_pct": 101}, "schema_violation"),
            ({"event_time": "2025-01-01T05:31:00"}, "schema_violation"),
            ({"schema_version": True}, "invalid_version"),
            ({"temperature_c": 10**400}, "invalid_value"),
        ):
            with self.subTest(change=change), self.assertRaises(RejectedEvent) as error:
                self.registry.normalize(json.dumps({**new, **change}).encode())
            self.assertEqual(error.exception.code, code)

    def test_mixed_batch_commits_after_storage_and_can_be_replayed(self):
        messages = []
        for offset, record in enumerate(sample_records("all")):
            message = Mock()
            message.error.return_value = None
            message.topic.return_value = "iot-telemetry"
            message.partition.return_value = 0
            message.offset.return_value = offset
            message.value.return_value = (
                record if isinstance(record, bytes) else json.dumps(record).encode()
            )
            messages.append(message)

        def check_commit(*, offsets, asynchronous):
            self.assertFalse(asynchronous)
            self.assertEqual([(p.topic, p.partition, p.offset) for p in offsets], [
                ("iot-telemetry", 0, 6),
            ])
            self.assertEqual(
                self.warehouse.sql("SELECT kafka_offset FROM sensor_readings ORDER BY 1").fetchall(),
                [(0,), (1,), (5,)],
            )
            self.assertEqual(
                self.warehouse.sql("SELECT kafka_offset, error_code FROM dead_letters ORDER BY 1")
                .fetchall(),
                [(2, "schema_violation"), (3, "unknown_version"), (4, "invalid_json")],
            )
            return []

        consumer = Mock()
        consumer.consume.side_effect = [messages, messages, KeyboardInterrupt]
        consumer.commit.side_effect = check_commit
        output = io.StringIO()
        with redirect_stdout(output), self.assertRaises(KeyboardInterrupt):
            consume_batches(consumer, self.warehouse, self.registry, 100, 2)
        self.assertEqual(consumer.commit.call_count, 2)
        self.assertEqual(consumer.consume.call_args.kwargs, {"num_messages": 100, "timeout": 2})
        events = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(
            [event["schema_version"] for event in events if event["event"] == "schema_version_seen"],
            [1, 2],
        )
        self.assertEqual(events[-1]["processed_total"], 12)
        self.assertEqual(events[-1]["rejected_total"], 6)

    def test_rejection_write_failure_rolls_back_valid_readings(self):
        now = datetime.now(timezone.utc)
        reading = ("iot-telemetry", 0, 0, 1, "sensor-01", now, 24.5, None, now)
        invalid_rejection = ("iot-telemetry", 0, 1, None, None, "reason", b"bad", now)
        with self.assertRaises(duckdb.ConstraintException):
            write_batch(self.warehouse, [reading], [invalid_rejection])
        self.assertEqual(self.warehouse.sql("SELECT count(*) FROM sensor_readings").fetchone(), (0,))
        self.assertEqual(self.warehouse.sql("SELECT count(*) FROM dead_letters").fetchone(), (0,))

    def test_bulk_insert_preserves_nulls_binary_payloads_and_large_offsets(self):
        now = datetime.now(timezone.utc)
        first_offset = 2**40
        readings = [
            ("iot-telemetry", 0, first_offset, 1, "sensor-01", now, 24.5, None, now),
        ]
        rejections = [
            ("iot-telemetry", 0, first_offset + 1, None, "empty_payload", "Missing", None, now),
            ("iot-telemetry", 0, first_offset + 2, None, "invalid_json", "Bad JSON", b"\x00\xff", now),
        ]
        write_batch(self.warehouse, readings, rejections)
        self.assertEqual(
            self.warehouse.sql("SELECT kafka_offset, battery_pct FROM sensor_readings").fetchall(),
            [(first_offset, None)],
        )
        self.assertEqual(
            self.warehouse.sql("""
                SELECT kafka_offset, schema_version, raw_payload
                FROM dead_letters ORDER BY kafka_offset
            """).fetchall(),
            [(first_offset + 1, None, None), (first_offset + 2, None, b"\x00\xff")],
        )
