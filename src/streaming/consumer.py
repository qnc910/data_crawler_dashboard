"""Streaming event consumer loading events into DuckDB raw.stream_events."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

from src.config import (
    DEFAULT_KAFKA_BOOTSTRAP,
    DEFAULT_KAFKA_TOPIC,
    LOCAL_STREAM_FILE,
    WAREHOUSE_PATH,
    ensure_directories,
)

CREATE_STREAM_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.stream_events (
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


def upsert_events_to_duckdb(events: list[dict], warehouse_path: Path = WAREHOUSE_PATH) -> int:
    """Insert stream events into DuckDB idempotently by event_id."""
    if not events:
        return 0
    ensure_directories()
    conn = duckdb.connect(str(warehouse_path))
    inserted = 0
    try:
        conn.execute(CREATE_STREAM_TABLE_SQL)
        for ev in events:
            event_id = ev.get("event_id")
            if not event_id:
                continue
            exists = conn.execute(
                "SELECT 1 FROM raw.stream_events WHERE event_id = ? LIMIT 1",
                [event_id],
            ).fetchone()
            if exists:
                continue
            conn.execute(
                """
                INSERT INTO raw.stream_events (
                    event_id, event_type, order_id, customer_id,
                    product_id, channel, amount_gbp, event_timestamp
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    event_id,
                    ev.get("event_type"),
                    ev.get("order_id"),
                    ev.get("customer_id"),
                    ev.get("product_id"),
                    ev.get("channel"),
                    float(ev.get("amount_gbp") or 0.0),
                    ev.get("event_timestamp"),
                ],
            )
            inserted += 1
    finally:
        conn.close()
    return inserted


def consume_local(stream_file: Path = LOCAL_STREAM_FILE, warehouse_path: Path = WAREHOUSE_PATH) -> int:
    """Read local JSONL stream events and load them into DuckDB."""
    if not stream_file.exists():
        return 0
    events: list[dict] = []
    with stream_file.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    return upsert_events_to_duckdb(events, warehouse_path=warehouse_path)


def consume_kafka(
    bootstrap_servers: str = DEFAULT_KAFKA_BOOTSTRAP,
    topic: str = DEFAULT_KAFKA_TOPIC,
    max_messages: int = 100,
    timeout_ms: int = 5000,
    warehouse_path: Path = WAREHOUSE_PATH,
) -> int:
    """Consume a micro-batch of messages from Kafka and store them in DuckDB."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="duckdb-stream-sink",
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    events: list[dict] = []
    try:
        for msg in consumer:
            events.append(msg.value)
            if len(events) >= max_messages:
                break
    finally:
        consumer.close()

    return upsert_events_to_duckdb(events, warehouse_path=warehouse_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume streaming events into DuckDB.")
    parser.add_argument("--mode", choices=["local", "kafka"], default="local")
    parser.add_argument("--bootstrap", default=DEFAULT_KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_KAFKA_TOPIC)
    parser.add_argument("--max-messages", type=int, default=100)
    args = parser.parse_args()

    if args.mode == "kafka":
        count = consume_kafka(
            bootstrap_servers=args.bootstrap,
            topic=args.topic,
            max_messages=args.max_messages,
        )
        print(f"Consumed {count} Kafka events into DuckDB raw.stream_events.")
    else:
        count = consume_local()
        print(f"Loaded {count} local JSONL events into DuckDB raw.stream_events.")


if __name__ == "__main__":
    main()
