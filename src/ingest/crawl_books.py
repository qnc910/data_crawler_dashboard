"""Web crawler for public e-commerce product data (books.toscrape.com).

Supports respectful crawling with retries, rate limiting, Pydantic schema
validation, and automatic fallback to a local seed snapshot when offline.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from pydantic import BaseModel, Field, field_validator
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import BOOKS_BASE_URL, BRONZE_DIR, SEED_DIR, ensure_directories

RATING_MAP = {
    "One": 1,
    "Two": 2,
    "Three": 3,
    "Four": 4,
    "Five": 5,
}


class CrawledProduct(BaseModel):
    """Validated schema for a crawled e-commerce product record."""

    product_id: str
    title: str
    category: str
    price_gbp: float = Field(ge=0.0)
    rating: int = Field(ge=1, le=5)
    in_stock: bool
    stock_qty_est: int = Field(ge=0)
    product_url: str
    source_system: str
    crawled_at: str

    @field_validator("title", "category")
    @classmethod
    def strip_text(cls, value: str) -> str:
        return " ".join(value.split())


def build_session() -> requests.Session:
    """Create an HTTP session with exponential backoff retries."""
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "User-Agent": (
                "DataEngineerLearningBot/1.0 "
                "(educational mini-project; respectful rate limit)"
            )
        }
    )
    return session


def _make_product_id(product_url: str, title: str) -> str:
    digest = hashlib.md5(f"{product_url}|{title}".encode("utf-8")).hexdigest()[:12]
    return f"PRD-{digest.upper()}"


def _parse_price(price_raw: str) -> float:
    match = re.search(r"[\d]+(?:\.[\d]+)?", price_raw)
    if not match:
        raise ValueError(f"Unable to parse price from {price_raw!r}")
    return round(float(match.group(0)), 2)


def _parse_rating(article_tag: BeautifulSoup) -> int:
    rating_tag = article_tag.select_one("p.star-rating")
    if rating_tag is None:
        return 3
    for cls in rating_tag.get("class", []):
        if cls in RATING_MAP:
            return RATING_MAP[cls]
    return 3


def fetch_categories(
    session: requests.Session,
    base_url: str = BOOKS_BASE_URL,
    timeout: int = 10,
) -> list[tuple[str, str]]:
    """Fetch category names and absolute URLs from the bookstore homepage."""
    response = session.get(base_url, timeout=timeout)
    response.raise_for_status()
    response.encoding = "utf-8"

    soup = BeautifulSoup(response.text, "html.parser")
    links = soup.select("div.side_categories ul li ul li a")
    categories: list[tuple[str, str]] = []
    for link in links:
        name = " ".join(link.get_text(strip=True).split())
        href = link.get("href", "")
        if name and href:
            categories.append((name, urljoin(base_url, href)))
    return categories


def parse_listing_page(
    html: str,
    category_name: str,
    page_url: str,
    crawled_at: str,
) -> tuple[list[CrawledProduct], str | None]:
    """Parse product cards and optional next-page URL from a category page."""
    soup = BeautifulSoup(html, "html.parser")
    products: list[CrawledProduct] = []

    for idx, card in enumerate(soup.select("article.product_pod")):
        title_el = card.select_one("h3 a")
        price_el = card.select_one("p.price_color")
        avail_el = card.select_one("p.instock.availability")
        if title_el is None or price_el is None:
            continue

        title = title_el.get("title") or title_el.get_text(strip=True)
        rel_href = title_el.get("href", "")
        product_url = urljoin(page_url, rel_href)
        price_gbp = _parse_price(price_el.get_text(strip=True))
        avail_text = avail_el.get_text(" ", strip=True).lower() if avail_el else ""
        in_stock = "in stock" in avail_text
        # Listing pages do not show exact inventory count; derive deterministic estimate.
        stock_qty = ((idx * 7 + len(title)) % 45 + 5) if in_stock else 0

        products.append(
            CrawledProduct(
                product_id=_make_product_id(product_url, title),
                title=title,
                category=category_name,
                price_gbp=price_gbp,
                rating=_parse_rating(card),
                in_stock=in_stock,
                stock_qty_est=stock_qty,
                product_url=product_url,
                source_system="books_toscrape_live",
                crawled_at=crawled_at,
            )
        )

    next_link = soup.select_one("li.next a")
    next_url = urljoin(page_url, next_link["href"]) if next_link and next_link.get("href") else None
    return products, next_url


def crawl_books_live(
    max_categories: int = 8,
    max_pages_per_category: int = 2,
    delay_seconds: float = 0.25,
) -> list[CrawledProduct]:
    """Crawl public bookstore catalog across multiple categories."""
    session = build_session()
    crawled_at = datetime.now(timezone.utc).isoformat()
    categories = fetch_categories(session)[:max_categories]

    collected: list[CrawledProduct] = []
    for category_name, category_url in categories:
        current_url: str | None = category_url
        page_count = 0
        while current_url and page_count < max_pages_per_category:
            resp = session.get(current_url, timeout=10)
            resp.raise_for_status()
            resp.encoding = "utf-8"

            page_products, next_url = parse_listing_page(
                html=resp.text,
                category_name=category_name,
                page_url=current_url,
                crawled_at=crawled_at,
            )
            collected.extend(page_products)
            current_url = next_url
            page_count += 1
            if delay_seconds > 0:
                time.sleep(delay_seconds)

    return collected


def load_offline_seed(seed_path: Path | None = None) -> list[CrawledProduct]:
    """Load fallback product snapshot from local JSON seed file."""
    path = seed_path or (SEED_DIR / "books_seed.json")
    with path.open("r", encoding="utf-8") as f:
        raw_items = json.load(f)

    crawled_at = datetime.now(timezone.utc).isoformat()
    products: list[CrawledProduct] = []
    for item in raw_items:
        item_with_ts = {
            **item,
            "source_system": "books_offline_seed",
            "crawled_at": crawled_at,
        }
        products.append(CrawledProduct(**item_with_ts))
    return products


def save_products_parquet(products: Iterable[CrawledProduct], output_path: Path) -> Path:
    """Persist validated product records to Bronze Parquet storage."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame([p.model_dump() for p in products])
    df.to_parquet(output_path, index=False)
    return output_path


def run_crawl(
    max_categories: int = 8,
    max_pages_per_category: int = 2,
    force_offline: bool = False,
) -> tuple[Path, int, str]:
    """Run product crawler with automatic offline seed fallback.

    Returns:
        Tuple of (output_parquet_path, row_count, source_mode).
    """
    ensure_directories()
    output_path = BRONZE_DIR / "products.parquet"

    if not force_offline:
        try:
            products = crawl_books_live(
                max_categories=max_categories,
                max_pages_per_category=max_pages_per_category,
            )
            if products:
                save_products_parquet(products, output_path)
                return output_path, len(products), "live_crawl"
        except Exception as exc:  # noqa: BLE001
            print(f"[WARN] Live crawl failed ({exc}); falling back to offline seed.")

    products = load_offline_seed()
    save_products_parquet(products, output_path)
    return output_path, len(products), "offline_seed"


def main() -> None:
    parser = argparse.ArgumentParser(description="Crawl e-commerce product catalog.")
    parser.add_argument("--max-categories", type=int, default=8)
    parser.add_argument("--max-pages", type=int, default=2)
    parser.add_argument("--offline", action="store_true", help="Use local seed snapshot.")
    args = parser.parse_args()

    out_path, count, mode = run_crawl(
        max_categories=args.max_categories,
        max_pages_per_category=args.max_pages,
        force_offline=args.offline,
    )
    print(f"Saved {count} products ({mode}) -> {out_path}")


if __name__ == "__main__":
    main()
