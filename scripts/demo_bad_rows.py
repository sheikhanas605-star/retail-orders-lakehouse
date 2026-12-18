"""Failure demo: break one day's order lines in the source database, then fix them.

    python -m scripts.demo_bad_rows --date 2026-12-14 --break   # 300 lines get a negative qty
    python -m scripts.demo_bad_rows --date 2026-12-14 --fix     # put them back

--break subtracts 1000 from the quantity of COUNT order lines placed that day, as if a bug in
the shop sent them broken. Rerunning that day in Airflow then quarantines them, check_quality
fails, dbt is skipped and the failure alert fires. --fix adds the 1000 back; the generator's own
bad rows only ever have qty 0 or -1, so they are never touched.
"""

from __future__ import annotations

import argparse
import datetime as dt

SHIFT = 1000

DAY_ITEMS = """
    SELECT oi.order_item_id FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
    WHERE o.order_ts >= %(day)s AND o.order_ts < %(next_day)s
"""


def main() -> None:
    parser = argparse.ArgumentParser(description="Break or fix one day's order lines (failure demo).")
    parser.add_argument("--date", type=dt.date.fromisoformat, required=True, help="order date, YYYY-MM-DD")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--break", dest="action", action="store_const", const="break")
    action.add_argument("--fix", dest="action", action="store_const", const="fix")
    parser.add_argument("--count", type=int, default=300, help="order lines to break (default 300)")
    args = parser.parse_args()

    import psycopg2
    from dotenv import load_dotenv

    load_dotenv()
    params = {"day": args.date, "next_day": args.date + dt.timedelta(days=1), "shift": SHIFT, "n": args.count}
    conn = psycopg2.connect("")  # reads PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE
    with conn, conn.cursor() as cur:
        if args.action == "break":
            cur.execute(f"""
                UPDATE order_items SET qty = qty - %(shift)s
                WHERE order_item_id IN ({DAY_ITEMS} AND oi.qty > 0 ORDER BY oi.order_item_id LIMIT %(n)s)
            """, params)
        else:
            cur.execute(f"""
                UPDATE order_items SET qty = qty + %(shift)s
                WHERE qty <= -%(shift)s / 2 AND order_item_id IN ({DAY_ITEMS})
            """, params)
        print(f"{args.date}: {args.action} -> {cur.rowcount} order lines changed")
    conn.close()


if __name__ == "__main__":
    main()
