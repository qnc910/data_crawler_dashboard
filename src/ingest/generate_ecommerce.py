"""Generate realistic e-commerce customers, orders, items, and payments.

Uses crawled products in Bronze storage so downstream joins reflect real
scraped catalog items, while injecting realistic data-quality anomalies
(duplicates, whitespace/case drift, missing values) for dbt Silver cleaning.
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from faker import Faker

from src.config import BRONZE_DIR, ensure_directories

CITIES = [
    ("Ho Chi Minh City", "Vietnam"),
    ("Hanoi", "Vietnam"),
    ("Da Nang", "Vietnam"),
    ("Singapore", "Singapore"),
    ("Bangkok", "Thailand"),
    ("London", "United Kingdom"),
]

ORDER_STATUSES = ["completed", "completed", "completed", "pending", "cancelled", "returned"]
CHANNELS = ["web", "mobile_app", "marketplace"]
PAYMENT_METHODS = ["credit_card", "bank_transfer", "e_wallet", "cod"]
SEGMENTS = ["retail", "vip", "wholesale"]


def generate_customers(num_customers: int, rng: random.Random, fake: Faker) -> pd.DataFrame:
    """Generate customer records with slight raw-layer formatting noise."""
    base_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
    rows: list[dict] = []

    for idx in range(1, num_customers + 1):
        city, country = rng.choice(CITIES)
        email = fake.email()
        # Inject realistic noise for dbt staging normalization
        if idx % 17 == 0:
            email = f"  {email.upper()} "
        if idx % 23 == 0:
            city = None

        rows.append(
            {
                "customer_id": f"CUS-{idx:04d}",
                "full_name": fake.name(),
                "email": email,
                "city": city,
                "country": country,
                "signup_date": (base_date + timedelta(days=rng.randint(0, 360))).date().isoformat(),
                "customer_segment": rng.choices(SEGMENTS, weights=[0.7, 0.2, 0.1], k=1)[0],
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
        )

    # Inject ~3% duplicate customer rows to test deduplication in Silver
    dup_count = max(1, num_customers // 30)
    for dup_row in rng.sample(rows, k=dup_count):
        rows.append({**dup_row, "updated_at": datetime.now(timezone.utc).isoformat()})

    return pd.DataFrame(rows)


def generate_orders_and_details(
    num_orders: int,
    customers_df: pd.DataFrame,
    products_df: pd.DataFrame,
    rng: random.Random,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Generate orders, order_items, and payments linked to real products."""
    customer_ids = customers_df["customer_id"].unique().tolist()
    product_records = products_df[["product_id", "price_gbp"]].to_dict("records")
    end_ts = datetime.now(timezone.utc)
    start_ts = end_ts - timedelta(days=90)

    orders: list[dict] = []
    order_items: list[dict] = []
    payments: list[dict] = []

    item_seq = 1
    for idx in range(1, num_orders + 1):
        order_id = f"ORD-{idx:05d}"
        customer_id = rng.choice(customer_ids)
        order_ts = start_ts + timedelta(
            days=rng.randint(0, 89),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
        )
        status = rng.choice(ORDER_STATUSES)
        channel = rng.choices(CHANNELS, weights=[0.5, 0.35, 0.15], k=1)[0]
        shipping_fee = round(rng.choice([0.0, 2.5, 4.99, 7.5]), 2)

        orders.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "order_timestamp": order_ts.isoformat(),
                "status": status,
                "channel": channel,
                "shipping_fee_gbp": shipping_fee,
                "ingested_at": end_ts.isoformat(),
            }
        )

        chosen_products = rng.sample(product_records, k=rng.randint(1, min(4, len(product_records))))
        items_gross = 0.0
        for prod in chosen_products:
            qty = rng.randint(1, 3)
            unit_price = float(prod["price_gbp"])
            discount_pct = rng.choice([0.0, 0.0, 0.0, 0.05, 0.10, 0.15])
            line_total = qty * unit_price * (1.0 - discount_pct)
            items_gross += line_total

            order_items.append(
                {
                    "order_item_id": f"ITM-{item_seq:06d}",
                    "order_id": order_id,
                    "product_id": prod["product_id"],
                    "quantity": qty,
                    "unit_price_gbp": unit_price,
                    "discount_pct": discount_pct,
                }
            )
            item_seq += 1

        total_due = round(items_gross + shipping_fee, 2)
        if status == "completed":
            pay_status = "paid"
        elif status == "pending":
            pay_status = "pending"
        elif status == "returned":
            pay_status = "refunded"
        else:
            pay_status = rng.choice(["failed", "refunded"])

        payments.append(
            {
                "payment_id": f"PAY-{idx:05d}",
                "order_id": order_id,
                "payment_method": rng.choice(PAYMENT_METHODS),
                "payment_status": pay_status,
                "amount_gbp": total_due,
                "paid_at": (order_ts + timedelta(minutes=rng.randint(1, 30))).isoformat(),
            }
        )

    # Inject duplicate order records to test Silver deduplication
    dup_orders = rng.sample(orders, k=max(1, num_orders // 40))
    for dup in dup_orders:
        orders.append({**dup, "ingested_at": (end_ts + timedelta(seconds=5)).isoformat()})

    return pd.DataFrame(orders), pd.DataFrame(order_items), pd.DataFrame(payments)


def run_generation(
    num_customers: int = 80,
    num_orders: int = 400,
    seed: int = 42,
) -> dict[str, int]:
    """Generate operational Parquet files in Bronze layer and return row counts."""
    ensure_directories()
    products_path = BRONZE_DIR / "products.parquet"
    if not products_path.exists():
        raise FileNotFoundError(
            f"Missing {products_path}. Run crawl_books.py before generating orders."
        )

    products_df = pd.read_parquet(products_path)
    rng = random.Random(seed)
    fake = Faker()
    fake.seed_instance(seed)

    customers_df = generate_customers(num_customers=num_customers, rng=rng, fake=fake)
    orders_df, order_items_df, payments_df = generate_orders_and_details(
        num_orders=num_orders,
        customers_df=customers_df,
        products_df=products_df,
        rng=rng,
    )

    customers_df.to_parquet(BRONZE_DIR / "customers.parquet", index=False)
    orders_df.to_parquet(BRONZE_DIR / "orders.parquet", index=False)
    order_items_df.to_parquet(BRONZE_DIR / "order_items.parquet", index=False)
    payments_df.to_parquet(BRONZE_DIR / "payments.parquet", index=False)

    counts = {
        "products": len(products_df),
        "customers": len(customers_df),
        "orders": len(orders_df),
        "order_items": len(order_items_df),
        "payments": len(payments_df),
    }

    manifest_path = BRONZE_DIR / "_ingest_manifest.json"
    with manifest_path.open("w", encoding="utf-8") as f:
        json.dump(
            {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "seed": seed,
                "row_counts": counts,
            },
            f,
            indent=2,
        )
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic e-commerce datasets.")
    parser.add_argument("--customers", type=int, default=80)
    parser.add_argument("--orders", type=int, default=400)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    counts = run_generation(
        num_customers=args.customers,
        num_orders=args.orders,
        seed=args.seed,
    )
    print(f"Generated Bronze datasets: {counts}")


if __name__ == "__main__":
    main()
