"""End-to-end ELT orchestrator: Crawl -> Generate -> DuckDB Bronze -> dbt Silver/Gold -> Tests."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb
from rich.console import Console
from rich.table import Table

from src.config import DBT_PROJECT_DIR, LOCAL_STREAM_FILE, WAREHOUSE_PATH, ensure_directories
from src.ingest.crawl_books import run_crawl
from src.ingest.generate_ecommerce import run_generation
from src.ingest.load_duckdb import load_bronze_to_duckdb
from src.streaming.producer import produce_local

console = Console()


def _resolve_dbt_executable() -> str:
    venv_dbt = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if venv_dbt.exists():
        return str(venv_dbt)
    system_dbt = shutil.which("dbt")
    if system_dbt:
        return system_dbt
    raise FileNotFoundError("Could not find 'dbt' executable in Python environment or PATH.")


def _run_dbt_command(args: list[str]) -> None:
    dbt_bin = _resolve_dbt_executable()
    env = os.environ.copy()
    env["DBT_DUCKDB_PATH"] = str(WAREHOUSE_PATH)
    cmd = [dbt_bin, *args, "--profiles-dir", str(DBT_PROJECT_DIR)]
    result = subprocess.run(cmd, cwd=str(DBT_PROJECT_DIR), env=env, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"dbt command failed ({result.returncode}): {' '.join(cmd)}")


def _print_warehouse_summary(warehouse_path: Path) -> None:
    conn = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT table_schema, table_name, table_type
            FROM information_schema.tables
            WHERE table_schema IN ('raw', 'silver', 'gold')
            ORDER BY
                CASE table_schema WHEN 'raw' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END,
                table_name
            """
        ).fetchall()

        table = Table(title="DuckDB Warehouse Summary (Bronze -> Silver -> Gold)")
        table.add_column("Schema", style="cyan")
        table.add_column("Table / View", style="green")
        table.add_column("Type", style="magenta")
        table.add_column("Rows", justify="right", style="yellow")

        for schema, name, tbl_type in rows:
            cnt = conn.execute(f"SELECT COUNT(*) FROM {schema}.{name};").fetchone()[0]
            table.add_row(schema, name, tbl_type, f"{cnt:,}")
        console.print(table)
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run E-Commerce Data Engineering ELT pipeline.")
    parser.add_argument("--offline", action="store_true", help="Force offline product seed.")
    parser.add_argument("--skip-crawl", action="store_true", help="Reuse existing products.parquet.")
    parser.add_argument("--max-categories", type=int, default=8)
    parser.add_argument("--max-pages", type=int, default=2)
    parser.add_argument("--customers", type=int, default=80)
    parser.add_argument("--orders", type=int, default=400)
    parser.add_argument("--stream-events", type=int, default=30)
    parser.add_argument("--skip-dbt", action="store_true")
    args = parser.parse_args()

    started = time.perf_counter()
    ensure_directories()

    if not args.skip_crawl:
        console.rule("[bold blue]Step 1/5: Ingest Product Catalog (Web Crawler)[/bold blue]")
        _, prod_count, mode = run_crawl(
            max_categories=args.max_categories,
            max_pages_per_category=args.max_pages,
            force_offline=args.offline,
        )
        console.print(f"Crawled/loaded [bold]{prod_count}[/bold] products (mode: [cyan]{mode}[/cyan]).")
    else:
        console.rule("[bold blue]Step 1/5: Reusing Existing Product Catalog[/bold blue]")

    console.rule("[bold blue]Step 2/5: Generate Operational E-Commerce Data[/bold blue]")
    counts = run_generation(num_customers=args.customers, num_orders=args.orders)
    console.print(f"Bronze row counts: {counts}")

    if args.stream_events > 0:
        console.rule("[bold blue]Step 3/5: Simulate Local Stream Events[/bold blue]")
        if LOCAL_STREAM_FILE.exists():
            LOCAL_STREAM_FILE.unlink()
        produced = produce_local(num_events=args.stream_events, interval_sec=0.0)
        console.print(f"Produced [bold]{produced}[/bold] streaming events to {LOCAL_STREAM_FILE.name}.")

    console.rule("[bold blue]Step 4/5: Load Bronze & Stream Data into DuckDB[/bold blue]")
    loaded = load_bronze_to_duckdb()
    console.print(f"Loaded DuckDB raw tables: {loaded}")

    if not args.skip_dbt:
        console.rule("[bold blue]Step 5/5: Run dbt Transformations & Data Quality Tests[/bold blue]")
        _run_dbt_command(["run"])
        _run_dbt_command(["test"])

    _print_warehouse_summary(WAREHOUSE_PATH)
    elapsed = time.perf_counter() - started
    console.print(f"\n[bold green]Pipeline completed successfully in {elapsed:.2f}s![/bold green]")


if __name__ == "__main__":
    main()
