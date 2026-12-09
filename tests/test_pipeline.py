"""Unit and integration tests for ingestion, crawler parsing, and DuckDB loading."""

from __future__ import annotations

from pathlib import Path

import duckdb

from src.ingest.crawl_books import load_offline_seed, parse_listing_page
from src.ingest.generate_ecommerce import run_generation
from src.ingest.load_duckdb import load_bronze_to_duckdb

SAMPLE_HTML = """
<html>
  <body>
    <ol class="row">
      <li>
        <article class="product_pod">
          <p class="star-rating Four"></p>
          <h3><a href="book-1/index.html" title="Clean Data Pipelines">Clean Data Pipelines</a></h3>
          <p class="price_color">£34.50</p>
          <p class="instock availability">In stock</p>
        </article>
      </li>
    </ol>
    <li class="next"><a href="page-2.html">next</a></li>
  </body>
</html>
"""


def test_parse_listing_page() -> None:
    products, next_url = parse_listing_page(
        html=SAMPLE_HTML,
        category_name="Data Engineering",
        page_url="https://books.toscrape.com/catalogue/category/books/data/index.html",
        crawled_at="2026-01-01T00:00:00+00:00",
    )
    assert len(products) == 1
    product = products[0]
    assert product.title == "Clean Data Pipelines"
    assert product.category == "Data Engineering"
    assert product.price_gbp == 34.50
    assert product.rating == 4
    assert product.in_stock is True
    assert next_url == "https://books.toscrape.com/catalogue/category/books/data/page-2.html"


def test_load_offline_seed() -> None:
    products = load_offline_seed()
    assert len(products) >= 20
    assert all(p.price_gbp > 0 for p in products)


def test_bronze_generation_and_duckdb_load(tmp_path: Path) -> None:
    # Verify generation works with existing products.parquet if present, or skip cleanly
    from src.config import BRONZE_DIR
    from src.ingest.crawl_books import run_crawl

    run_crawl(force_offline=True)
    counts = run_generation(num_customers=15, num_orders=40, seed=123)
    assert counts["customers"] >= 15
    assert counts["orders"] >= 40

    test_db = tmp_path / "test_warehouse.duckdb"
    loaded = load_bronze_to_duckdb(warehouse_path=test_db, bronze_dir=BRONZE_DIR)
    assert loaded["raw.products"] >= 20
    assert loaded["raw.orders"] >= 40

    conn = duckdb.connect(str(test_db), read_only=True)
    try:
        cnt = conn.execute("SELECT COUNT(*) FROM raw.customers;").fetchone()[0]
        assert cnt >= 15
    finally:
        conn.close()


def test_stream_consumer_idempotency(tmp_path: Path) -> None:
    from src.streaming.consumer import upsert_events_to_duckdb

    test_db = tmp_path / "stream_test.duckdb"
    sample_events = [
        {
            "event_id": "EVT-TEST-001",
            "event_type": "order_placed",
            "order_id": "STR-10001",
            "customer_id": "CUS-0001",
            "product_id": "PRD-A101",
            "channel": "web",
            "amount_gbp": 51.77,
            "event_timestamp": "2026-12-09T12:00:00+00:00",
        }
    ]
    first_insert = upsert_events_to_duckdb(sample_events, warehouse_path=test_db)
    second_insert = upsert_events_to_duckdb(sample_events, warehouse_path=test_db)
    assert first_insert == 1
    assert second_insert == 0
