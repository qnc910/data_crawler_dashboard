"""Load Bronze Parquet datasets and local streaming JSONL events into DuckDB raw schema."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

from src.config import BRONZE_DIR, LOCAL_STREAM_FILE, WAREHOUSE_PATH, ensure_directories

BRONZE_TABLES = {
    "products": "products.parquet",
    "customers": "customers.parquet",
    "orders": "orders.parquet",
    "order_items": "order_items.parquet",
    "payments": "payments.parquet",
}


def load_bronze_to_duckdb(
    warehouse_path: Path = WAREHOUSE_PATH,
    bronze_dir: Path = BRONZE_DIR,
    stream_file: Path = LOCAL_STREAM_FILE,
) -> dict[str, int]:
    """Load all Bronze tables and any available stream events into DuckDB schema `raw`."""
    ensure_directories()
    conn = duckdb.connect(str(warehouse_path))
    loaded_counts: dict[str, int] = {}

    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw;")

        for table_name, filename in BRONZE_TABLES.items():
            parquet_path = bronze_dir / filename
            if not parquet_path.exists():
                raise FileNotFoundError(f"Missing Bronze Parquet file: {parquet_path}")

            # Use forward slashes for cross-platform DuckDB SQL compatibility.
            sql_path = parquet_path.as_posix()
            conn.execute(
                f"CREATE OR REPLACE TABLE raw.{table_name} AS "
                f"SELECT * FROM read_parquet('{sql_path}');"
            )
            count = conn.execute(f"SELECT COUNT(*) FROM raw.{table_name};").fetchone()[0]
            loaded_counts[f"raw.{table_name}"] = int(count)

        conn.execute(
            """
            CREATE OR REPLACE TABLE raw.stream_events (
                event_id VARCHAR PRIMARY KEY,
                event_type VARCHAR,
                order_id VARCHAR,
                customer_id VARCHAR,
                product_id VARCHAR,
                channel VARCHAR,
                amount_gbp DOUBLE,
                event_timestamp VARCHAR
            );
            """
        )

        if stream_file.exists() and stream_file.stat().st_size > 0:
            stream_sql_path = stream_file.as_posix()
            conn.execute(
                f"""
                INSERT INTO raw.stream_events
                SELECT
                    event_id, event_type, order_id, customer_id,
                    product_id, channel, amount_gbp, event_timestamp
                FROM read_json(
                    '{stream_sql_path}',
                    format='newline_delimited',
                    columns={{
                        event_id: 'VARCHAR',
                        event_type: 'VARCHAR',
                        order_id: 'VARCHAR',
                        customer_id: 'VARCHAR',
                        product_id: 'VARCHAR',
                        channel: 'VARCHAR',
                        amount_gbp: 'DOUBLE',
                        event_timestamp: 'VARCHAR'
                    }}
                )
                WHERE event_id IS NOT NULL
                ON CONFLICT (event_id) DO NOTHING;
                """
            )
        stream_count = conn.execute("SELECT COUNT(*) FROM raw.stream_events;").fetchone()[0]
        loaded_counts["raw.stream_events"] = int(stream_count)
    finally:
        conn.close()

    return loaded_counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Load Bronze files into DuckDB.")
    parser.add_argument("--db-path", type=Path, default=WAREHOUSE_PATH)
    args = parser.parse_args()

    counts = load_bronze_to_duckdb(warehouse_path=args.db_path)
    print(f"Loaded DuckDB raw tables: {counts}")


if __name__ == "__main__":
    main()
