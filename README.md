# Real-Time IoT Ingestion with Schema Drift Handling

A Python consumer streams simulated sensor readings from Apache Kafka into DuckDB. It accepts two firmware formats at the same time, produces a shared analytics schema, and records rejected events while continuing to consume.

```mermaid
flowchart LR
    A[Simulated sensors] --> B[Kafka telemetry topic]
    B --> C[Python consumer]
    C --> D[Validate by schema version]
    D -->|Valid| E[Normalize and enrich]
    E --> F[DuckDB sensor_readings]
    D -->|Rejected| G[DuckDB dead_letters]
    G --> H[Structured console alert]
```

## Run locally

You need Python 3.10 or later and Docker with Compose v2. Run the commands from the repository root.

```sh
python -m venv .venv
```

On Windows PowerShell, activate the environment with `\.venv\Scripts\Activate.ps1`. On macOS or Linux, use `source .venv/bin/activate`.

```sh
python -m pip install -r requirements.txt
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic iot-telemetry --partitions 1 --replication-factor 1
```

### Demonstrate a firmware upgrade

1. **Terminal 1** — Start the consumer and leave it running.

   ```sh
   python -m iot_pipeline.consumer
   ```

2. **Terminal 2** — Activate the same virtual environment and send the v1 message.

   ```sh
   python -m iot_pipeline.producer --stage v1
   ```

3. After Terminal 1 reports `schema_version_seen` for v1 and `batch_flushed` with one valid event, send the firmware update while the same consumer is running.

   ```sh
   python -m iot_pipeline.producer --stage upgrade
   ```

   The upgrade sends a valid v2 reading, a v2 reading with `"temperature_c": "broken"`, an unknown version, malformed JSON, and another valid v2 reading. On a fresh run, the counters reach **6 processed and 3 rejected**. The consumer emits alerts for `schema_violation`, `unknown_version`, and `invalid_json`.

   The bad temperature produces a console alert like this (timestamp omitted).

   ```json
   {"event":"data_quality_alert","level":"warning","topic":"iot-telemetry","partition":0,"offset":2,"schema_version":"2","code":"schema_violation","reason":"temperature_c failed the type check"}
   ```

4. After the final `batch_flushed` log, stop the consumer with Ctrl+C and inspect the DuckDB file. The local database has one writer process, so stop it before running the report from a second process.

   ```sh
   python -m iot_pipeline.report
   ```

   | Schema | Sensor | Event time (UTC) | °C | Battery % |
   | --- | --- | --- | ---: | ---: |
   | 1 | sensor-01 | 2025-01-01 05:30:00 | 24.5 | NULL |
   | 2 | sensor-01 | 2025-01-01 05:31:00 | 24.8 | 95 |
   | 2 | sensor-01 | 2025-01-01 05:32:00 | 25.1 | 95 |

### Sample analytics query

```sql
SELECT
    sensor_id,
    COUNT(*) AS reading_count,
    ROUND(AVG(temperature_c), 2) AS average_temperature_c
FROM sensor_readings
GROUP BY sensor_id;
```

To inspect rejected payloads as text, use `TRY(decode(raw_payload))` in a query on `dead_letters`. The table retains the original bytes, including payloads that cannot be decoded as UTF-8.

## Schema compatibility

| Version | Incoming fields | Output behavior |
| --- | --- | --- |
| [v1](iot_pipeline/schemas/v1.json) | `device_id`, `event_time`, `temperature` as a string | Trim the ID, cast temperature to a number, and set battery to `NULL`. |
| [v2](iot_pipeline/schemas/v2.json) | `sensor_id`, `event_time`, numeric `temperature_c`, optional `battery_pct` | Trim the ID and validate any battery reading against the 0–100 range. |

The consumer checks each message's integer `schema_version`, converts `event_time` to UTC, and adds `ingested_at`. Both schemas accept extra fields, so adding a field like `firmware_build` leaves ingestion running. For a renamed required field or a type change, deploy a new schema and mapping before producers switch versions. Keep support for earlier versions while devices still emit or replay them.

## Batching, recovery, and monitoring

- The consumer flushes after 100 messages or two seconds by default. Use `--batch-size` and `--flush-seconds` to tune this.
- Each flush uses one bulk insert per populated table. The consumer writes valid and rejected rows in one transaction, then commits Kafka offsets. On a restart after an interrupted commit, Kafka can replay the batch. The Kafka topic, partition, and offset form each table's primary key, so a replay with the same schema rules does not duplicate rows.
- `schema_version_seen` records the first observation of each supported version per run. `data_quality_alert` includes the reason and Kafka coordinates. `batch_flushed` carries batch counts and cumulative process counts, including replay attempts.
- The DuckDB file defaults to `data/telemetry.duckdb`. Keep the same broker, topic, consumer group, and database to resume a run. Use a new group with a fresh database to replay the demo from the beginning.

Stop the local broker with `docker compose down`. The Kafka volume and DuckDB file are retained.

## Project files

- [Producer](iot_pipeline/producer.py) and [consumer](iot_pipeline/consumer.py)
- [Schema registry and transformation](iot_pipeline/telemetry.py)
- [DuckDB sink](iot_pipeline/warehouse.py) and [report](iot_pipeline/report.py)
- [Kafka Compose setup](compose.yaml)

## Tests

```sh
python -m unittest discover -s tests -v
```

The tests exercise normalization, handling invalid events, atomic writes, and replay against DuckDB without requiring a broker.
