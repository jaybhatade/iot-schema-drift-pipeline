from pathlib import Path

import duckdb


def open_warehouse(path: Path) -> duckdb.DuckDBPyConnection:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(path))
    try:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS sensor_readings (
                topic VARCHAR,
                partition_id INTEGER,
                kafka_offset BIGINT,
                schema_version INTEGER NOT NULL,
                sensor_id VARCHAR NOT NULL,
                event_time_utc TIMESTAMPTZ NOT NULL,
                temperature_c DOUBLE NOT NULL,
                battery_pct DOUBLE,
                ingested_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (topic, partition_id, kafka_offset)
            );
            CREATE TABLE IF NOT EXISTS dead_letters (
                topic VARCHAR,
                partition_id INTEGER,
                kafka_offset BIGINT,
                schema_version VARCHAR,
                error_code VARCHAR NOT NULL,
                reason VARCHAR NOT NULL,
                raw_payload BLOB,
                rejected_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (topic, partition_id, kafka_offset)
            );
        """)
    except Exception:
        connection.close()
        raise
    return connection


def write_batch(connection: duckdb.DuckDBPyConnection, readings: list, rejections: list) -> None:
    connection.begin()
    try:
        # Bind one list per column. DuckDB expands the lists side by side into rows.
        if readings:
            connection.execute("""
                INSERT INTO sensor_readings (
                    topic, partition_id, kafka_offset, schema_version, sensor_id,
                    event_time_utc, temperature_c, battery_pct, ingested_at
                )
                SELECT
                    unnest(?::VARCHAR[]), unnest(?::INTEGER[]), unnest(?::BIGINT[]),
                    unnest(?::INTEGER[]), unnest(?::VARCHAR[]), unnest(?::TIMESTAMPTZ[]),
                    unnest(?::DOUBLE[]), unnest(?::DOUBLE[]), unnest(?::TIMESTAMPTZ[])
                ON CONFLICT DO NOTHING
            """, list(zip(*readings)))
        if rejections:
            connection.execute("""
                INSERT INTO dead_letters (
                    topic, partition_id, kafka_offset, schema_version, error_code,
                    reason, raw_payload, rejected_at
                )
                SELECT
                    unnest(?::VARCHAR[]), unnest(?::INTEGER[]), unnest(?::BIGINT[]),
                    unnest(?::VARCHAR[]), unnest(?::VARCHAR[]), unnest(?::VARCHAR[]),
                    unnest(?::BLOB[]), unnest(?::TIMESTAMPTZ[])
                ON CONFLICT DO NOTHING
            """, list(zip(*rejections)))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
