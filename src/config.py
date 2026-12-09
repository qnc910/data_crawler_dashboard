"""Central path and configuration settings for the Data Engineering project."""

from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SEED_DIR = DATA_DIR / "seed"
STREAM_DIR = DATA_DIR / "stream"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
WAREHOUSE_PATH = WAREHOUSE_DIR / "ecommerce.duckdb"
DBT_PROJECT_DIR = ROOT_DIR / "dbt_project"

BOOKS_BASE_URL = "https://books.toscrape.com/"
LOCAL_STREAM_FILE = STREAM_DIR / "events.jsonl"
DEFAULT_KAFKA_BOOTSTRAP = "localhost:9092"
DEFAULT_KAFKA_TOPIC = "ecommerce.order.events"


def ensure_directories() -> None:
    """Create required local data and warehouse directories if missing."""
    for directory in (BRONZE_DIR, SEED_DIR, STREAM_DIR, WAREHOUSE_DIR):
        directory.mkdir(parents=True, exist_ok=True)
