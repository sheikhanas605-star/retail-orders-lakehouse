"""Extracts each table's changes for a run date from Postgres into the bronze layer as Parquet.

    python -m extract.extract --date 2026-12-01
    python -m extract.extract --date 2026-12-01 --tables orders,payments
    python -m extract.extract --start 2026-11-15 --end 2026-12-14

Output: <LAKE_URI>/bronze/<table>/dt=<run date>/part-000.parquet
LAKE_URI is a local folder (./lake) or an S3 bucket (s3://my-bucket).

Each table's window comes from etl_watermarks (see windows.py). Rows are sorted by
primary key and written with a fixed schema, the date's folder is emptied first, and
the watermark row is saved only after the file is written. Running a date twice
therefore writes the same rows to the same place. Rerunning an older date, once later dates
have been extracted, keeps its bronze file as it is: the source has moved on since.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from extract.windows import compute_window

TS = pa.timestamp("us")
MONEY = pa.decimal128(10, 2)

TABLES: dict[str, dict] = {
    "customers": {
        "sql": """SELECT customer_id, name, email, city, tier, created_at, updated_at
                  FROM customers
                  WHERE updated_at >= %(low)s AND updated_at < %(high)s
                  ORDER BY customer_id""",
        "schema": pa.schema([
            ("customer_id", pa.int64()), ("name", pa.string()), ("email", pa.string()),
            ("city", pa.string()), ("tier", pa.string()), ("created_at", TS), ("updated_at", TS),
        ]),
    },
    "products": {
        "sql": """SELECT product_id, name, category, brand, price, created_at, updated_at
                  FROM products
                  WHERE updated_at >= %(low)s AND updated_at < %(high)s
                  ORDER BY product_id""",
        "schema": pa.schema([
            ("product_id", pa.int64()), ("name", pa.string()), ("category", pa.string()),
            ("brand", pa.string()), ("price", MONEY), ("created_at", TS), ("updated_at", TS),
        ]),
    },
    "orders": {
        "sql": """SELECT order_id, customer_id, order_ts, status, updated_at
                  FROM orders
                  WHERE updated_at >= %(low)s AND updated_at < %(high)s
                  ORDER BY order_id""",
        "schema": pa.schema([
            ("order_id", pa.int64()), ("customer_id", pa.int64()), ("order_ts", TS),
            ("status", pa.string()), ("updated_at", TS),
        ]),
    },
    # Items never change after the order is placed, so they ride on their order's order_ts.
    "order_items": {
        "sql": """SELECT oi.order_item_id, oi.order_id, oi.product_id, oi.qty, oi.unit_price
                  FROM order_items oi
                  JOIN orders o ON o.order_id = oi.order_id
                  WHERE o.order_ts >= %(low)s AND o.order_ts < %(high)s
                  ORDER BY oi.order_item_id""",
        "schema": pa.schema([
            ("order_item_id", pa.int64()), ("order_id", pa.int64()), ("product_id", pa.int64()),
            ("qty", pa.int32()), ("unit_price", MONEY),
        ]),
    },
    "payments": {
        "sql": """SELECT payment_id, order_id, method, amount, paid_ts, updated_at
                  FROM payments
                  WHERE updated_at >= %(low)s AND updated_at < %(high)s
                  ORDER BY payment_id""",
        "schema": pa.schema([
            ("payment_id", pa.int64()), ("order_id", pa.int64()), ("method", pa.string()),
            ("amount", MONEY), ("paid_ts", TS), ("updated_at", TS),
        ]),
    },
}


def lake_filesystem(lake_uri: str) -> tuple[pafs.FileSystem, str]:
    """A pyarrow filesystem and base path for a local folder or an s3:// URI."""
    if "://" not in lake_uri:
        lake_uri = os.path.abspath(lake_uri)
    return pafs.FileSystem.from_uri(lake_uri)


def write_partition(fs: pafs.FileSystem, base: str, table: str, run_date: dt.date, data: pa.Table) -> str:
    folder = f"{base.rstrip('/')}/bronze/{table}/dt={run_date.isoformat()}"
    fs.create_dir(folder, recursive=True)
    fs.delete_dir_contents(folder, missing_dir_ok=True)  # a rerun replaces the date, never adds to it
    path = f"{folder}/part-000.parquet"
    pq.write_table(data, path, filesystem=fs)
    return path


def extract_table(conn, fs, base: str, table: str, run_date: dt.date) -> int:
    spec = TABLES[table]
    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_date, low_ts, high_ts FROM etl_watermarks WHERE table_name = %s",
            (table,),
        )
        history = {day: (low, high) for day, low, high in cur.fetchall()}
    (low, high), is_rerun = compute_window(history, run_date)

    # Bronze is the record of what the source looked like at the time. Once a later date has
    # been extracted, rows from this window may have changed again (their updated_at moved on),
    # so pulling the window again would return fewer rows. Keep the file we already have.
    folder = f"{base.rstrip('/')}/bronze/{table}/dt={run_date.isoformat()}"
    later_dates_done = any(day > run_date for day in history)
    if is_rerun and later_dates_done and fs.get_file_info(f"{folder}/part-000.parquet").is_file:
        print(f"{run_date} {table:<12} kept: later dates already extracted, bronze for this date is final")
        return 0

    from psycopg2.extras import RealDictCursor

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(spec["sql"], {"low": low, "high": high})
        records = cur.fetchall()
    data = pa.Table.from_pylist([dict(r) for r in records], schema=spec["schema"])
    path = write_partition(fs, base, table, run_date, data)

    # Only now, with the file safely written, record the watermark.
    with conn, conn.cursor() as cur:  # commits only if the block finishes
        cur.execute(
            """
            INSERT INTO etl_watermarks (table_name, run_date, low_ts, high_ts, row_count)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (table_name, run_date)
            DO UPDATE SET row_count = EXCLUDED.row_count, extracted_at = now()
            """,
            (table, run_date, low, high, data.num_rows),
        )
    label = "rerun" if is_rerun else "new"
    print(f"{run_date} {table:<12} {data.num_rows:>6} rows  [{low} -> {high})  {label}  {path}")
    return data.num_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract changed rows from Postgres to bronze Parquet.")
    parser.add_argument("--date", type=dt.date.fromisoformat, help="a single run date, YYYY-MM-DD")
    parser.add_argument("--start", type=dt.date.fromisoformat, help="first run date of a range")
    parser.add_argument("--end", type=dt.date.fromisoformat, help="last run date of a range (inclusive)")
    parser.add_argument("--tables", default=",".join(TABLES), help="comma-separated tables (default: all)")
    args = parser.parse_args()
    if args.date:
        start = end = args.date
    elif args.start and args.end:
        start, end = args.start, args.end
    else:
        parser.error("give --date, or both --start and --end")
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = set(tables) - set(TABLES)
    if unknown:
        parser.error(f"unknown tables: {', '.join(sorted(unknown))}")

    import psycopg2
    from dotenv import load_dotenv

    load_dotenv()
    fs, base = lake_filesystem(os.environ.get("LAKE_URI", "./lake"))
    conn = psycopg2.connect("")  # reads PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE
    try:
        day = start
        while day <= end:
            for table in tables:
                extract_table(conn, fs, base, table, day)
            day += dt.timedelta(days=1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
