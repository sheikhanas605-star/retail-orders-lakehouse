"""Checks that bronze holds every row in Postgres: distinct keys in bronze = rows in the source table.

    python -m scripts.check_counts

A row that changed on several days appears in several bronze partitions, so the check
counts distinct primary keys rather than bronze rows.
"""

from __future__ import annotations

import os
import sys

import pyarrow.compute as pc
import pyarrow.dataset as ds

from extract.extract import lake_filesystem

KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}


def main() -> None:
    import psycopg2
    from dotenv import load_dotenv

    load_dotenv()
    fs, base = lake_filesystem(os.environ.get("LAKE_URI", "./lake"))
    conn = psycopg2.connect("")
    ok = True
    with conn, conn.cursor() as cur:
        print(f"{'table':<12} {'postgres':>9} {'bronze keys':>12} {'bronze rows':>12}")
        for table, key in KEYS.items():
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            source = cur.fetchone()[0]
            data = ds.dataset(f"{base.rstrip('/')}/bronze/{table}", filesystem=fs,
                              format="parquet", partitioning="hive").to_table(columns=[key])
            keys = pc.count_distinct(data[key]).as_py()
            match = "ok" if keys == source else "MISMATCH"
            ok &= keys == source
            print(f"{table:<12} {source:>9} {keys:>12} {data.num_rows:>12}  {match}")
    conn.close()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
