"""Checks one day's revenue end to end: dbt's mart_daily_sales against Postgres.

    python -m scripts.check_revenue --date 2026-12-14

Postgres is the source of truth; the dbt number has been through extract -> bronze ->
Spark -> silver -> dbt. If both agree to the paisa, nothing was lost or double counted.
Revenue = every order line with qty > 0 on non-cancelled orders placed that day.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys

SOURCE_SQL = """
    SELECT COALESCE(SUM(oi.qty * oi.unit_price), 0)
    FROM order_items oi
    JOIN orders o ON o.order_id = oi.order_id
    WHERE o.order_ts >= %(day)s AND o.order_ts < %(next_day)s
      AND oi.qty > 0
      AND o.status <> 'cancelled'
"""


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare one day's revenue: dbt vs Postgres.")
    parser.add_argument("--date", type=dt.date.fromisoformat, required=True, help="order date, YYYY-MM-DD")
    parser.add_argument("--duckdb", default="dbt/retail.duckdb", help="the dbt warehouse file")
    args = parser.parse_args()

    import duckdb
    import psycopg2
    from dotenv import load_dotenv

    load_dotenv()
    conn = psycopg2.connect("")  # reads PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE
    with conn, conn.cursor() as cur:
        cur.execute(SOURCE_SQL, {"day": args.date, "next_day": args.date + dt.timedelta(days=1)})
        source = cur.fetchone()[0]
    conn.close()

    with duckdb.connect(args.duckdb, read_only=True) as wh:
        row = wh.execute(
            "SELECT gross_revenue FROM mart_daily_sales WHERE order_date = ?", [args.date]
        ).fetchone()
    mart = row[0] if row else None

    match = mart is not None and source == mart
    print(f"{args.date}  postgres {source:>14,.2f}  dbt {mart if mart is None else f'{mart:,.2f}':>14}  "
          f"{'ok' if match else 'MISMATCH'}")
    sys.exit(0 if match else 1)


if __name__ == "__main__":
    main()
