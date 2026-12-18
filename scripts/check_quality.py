"""Data-quality gate: is one day's share of quarantined rows normal?

    python -m scripts.check_quality --date 2026-12-14 [--max-share 0.05]

For each table: quarantine rows / bronze rows for that dt. A normal day is around 1% or
less (the generator adds ~1% duplicate payment events and a few bad quantities). A spike
means the source sent broken data, so the pipeline stops here, before dbt, and the bad
day never reaches the marts. In Airflow it runs between bronze_to_silver and dbt_build.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys

import pyarrow.dataset as ds

from extract.extract import lake_filesystem

TABLES = ["customers", "products", "orders", "order_items", "payments"]


def count_rows(fs, path: str) -> int:
    """Rows in one dt folder, 0 if the folder does not exist (a day with no bad rows)."""
    try:
        return ds.dataset(path, filesystem=fs, format="parquet").count_rows()
    except FileNotFoundError:
        return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail if a day's quarantine share is too high.")
    parser.add_argument("--date", type=dt.date.fromisoformat, required=True, help="run date, YYYY-MM-DD")
    parser.add_argument("--max-share", type=float, default=0.05, help="highest normal share (default 0.05)")
    args = parser.parse_args()

    from dotenv import load_dotenv

    load_dotenv()
    fs, base = lake_filesystem(os.environ.get("LAKE_URI", "./lake"))
    base = base.rstrip("/")
    ok = True
    print(f"{'table':<12} {'bronze':>8} {'quarantine':>11} {'share':>7}")
    for table in TABLES:
        bronze = count_rows(fs, f"{base}/bronze/{table}/dt={args.date}")
        bad = count_rows(fs, f"{base}/quarantine/{table}/dt={args.date}")
        share = bad / bronze if bronze else 0.0
        verdict = "ok" if share <= args.max_share else f"TOO HIGH (limit {args.max_share:.0%})"
        ok &= share <= args.max_share
        print(f"{table:<12} {bronze:>8} {bad:>11} {share:>7.1%}  {verdict}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
