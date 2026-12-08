import argparse
import sys
from pathlib import Path

import duckdb

from . import DEFAULT_DATABASE


def main() -> None:
    parser = argparse.ArgumentParser(description="Show readings and rejected events in DuckDB.")
    parser.add_argument("--database", type=Path, default=Path(DEFAULT_DATABASE))
    args = parser.parse_args()
    if not args.database.is_file():
        parser.error(f"No DuckDB file at {args.database}. Run the consumer first.")

    # DuckDB renders Unicode borders even when stdout is redirected on Windows.
    sys.stdout.reconfigure(encoding="utf-8")
    with duckdb.connect(str(args.database), read_only=True) as warehouse:
        warehouse.execute("SET TimeZone = 'UTC'")
        print("Sensor readings")
        warehouse.sql("""
            SELECT schema_version, sensor_id, event_time_utc, temperature_c,
                   battery_pct, ingested_at
            FROM sensor_readings
            ORDER BY topic, partition_id, kafka_offset
        """).show()
        print("Dead letters")
        warehouse.sql("""
            SELECT topic, partition_id, kafka_offset, schema_version, error_code, reason
            FROM dead_letters
            ORDER BY topic, partition_id, kafka_offset
        """).show()


if __name__ == "__main__":
    main()
