"""Streaming event producer supporting local JSONL mode and Apache Kafka mode."""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

import pandas as pd

from src.config import (
    BRONZE_DIR,
    DEFAULT_KAFKA_BOOTSTRAP,
    DEFAULT_KAFKA_TOPIC,
    LOCAL_STREAM_FILE,
    ensure_directories,
)

EVENT_TYPES = ["page_view", "add_to_cart", "checkout_started", "order_placed"]
CHANNELS = ["web", "mobile_app", "marketplace"]


def _load_product_choices() -> list[tuple[str, float]]:
    products_path = BRONZE_DIR / "products.parquet"
    if products_path.exists():
        df = pd.read_parquet(products_path, columns=["product_id", "price_gbp"])
        if not df.empty:
            return list(zip(df["product_id"].tolist(), df["price_gbp"].tolist()))
    return [("PRD-A101", 51.77), ("PRD-A104", 47.82), ("PRD-A105", 54.23)]


def build_event(product_choices: list[tuple[str, float]], rng: random.Random) -> dict:
    """Create one realistic e-commerce stream event payload."""
    product_id, price = rng.choice(product_choices)
    event_type = rng.choices(EVENT_TYPES, weights=[0.45, 0.25, 0.15, 0.15], k=1)[0]
    qty = rng.randint(1, 3) if event_type == "order_placed" else 1
    return {
        "event_id": f"EVT-{uuid.uuid4().hex[:12].upper()}",
        "event_type": event_type,
        "order_id": f"STR-{rng.randint(10000, 99999)}" if event_type == "order_placed" else None,
        "customer_id": f"CUS-{rng.randint(1, 80):04d}",
        "product_id": product_id,
        "channel": rng.choice(CHANNELS),
        "amount_gbp": round(float(price) * qty, 2) if event_type in ("checkout_started", "order_placed") else 0.0,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def produce_local(num_events: int, interval_sec: float = 0.05, seed: int = 7) -> int:
    """Append simulated streaming events to local JSONL file."""
    ensure_directories()
    rng = random.Random(seed)
    products = _load_product_choices()

    with LOCAL_STREAM_FILE.open("a", encoding="utf-8") as f:
        for _ in range(num_events):
            event = build_event(products, rng)
            f.write(json.dumps(event) + "\n")
            if interval_sec > 0:
                time.sleep(interval_sec)
    return num_events


def produce_kafka(
    num_events: int,
    bootstrap_servers: str = DEFAULT_KAFKA_BOOTSTRAP,
    topic: str = DEFAULT_KAFKA_TOPIC,
    interval_sec: float = 0.1,
    seed: int = 7,
) -> int:
    """Publish streaming events to an Apache Kafka topic."""
    from kafka import KafkaProducer

    rng = random.Random(seed)
    products = _load_product_choices()
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    try:
        for _ in range(num_events):
            event = build_event(products, rng)
            producer.send(topic, value=event)
            if interval_sec > 0:
                time.sleep(interval_sec)
        producer.flush()
    finally:
        producer.close()
    return num_events


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce e-commerce streaming events.")
    parser.add_argument("--mode", choices=["local", "kafka"], default="local")
    parser.add_argument("--count", type=int, default=25)
    parser.add_argument("--interval", type=float, default=0.02)
    parser.add_argument("--bootstrap", default=DEFAULT_KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_KAFKA_TOPIC)
    args = parser.parse_args()

    if args.mode == "kafka":
        sent = produce_kafka(
            num_events=args.count,
            bootstrap_servers=args.bootstrap,
            topic=args.topic,
            interval_sec=args.interval,
        )
        print(f"Published {sent} events to Kafka topic '{args.topic}'.")
    else:
        sent = produce_local(num_events=args.count, interval_sec=args.interval)
        print(f"Appended {sent} events to {LOCAL_STREAM_FILE}.")


if __name__ == "__main__":
    main()
