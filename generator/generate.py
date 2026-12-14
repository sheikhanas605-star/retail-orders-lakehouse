"""Adds one day of activity to the shop database.

    python -m generator.generate --date 2026-12-01
    python -m generator.generate --start 2026-11-15 --end 2026-12-14

Each day runs in one transaction: late payments for yesterday's orders, customer and
price changes, new customers, new orders with items and payments, then status moves.
A day already listed in generated_days is skipped, so reruns (and Airflow backfills)
never add rows twice.
"""

from __future__ import annotations

import argparse
import datetime as dt
from decimal import Decimal

from generator import rows


def daterange(start: dt.date, end: dt.date):
    day = start
    while day <= end:
        yield day
        day += dt.timedelta(days=1)


def insert(cur, table: str, records: list[dict]) -> None:
    if not records:
        return
    from psycopg2.extras import execute_values

    columns = list(records[0])
    execute_values(
        cur,
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s",
        [tuple(r[c] for c in columns) for r in records],
    )


def next_id(cur, table: str, column: str) -> int:
    cur.execute(f"SELECT COALESCE(MAX({column}), 0) + 1 FROM {table}")
    return cur.fetchone()[0]


def run_day(conn, day: dt.date) -> None:
    with conn:  # one transaction: the whole day lands, or none of it does
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM generated_days WHERE day = %s", (day,))
            if cur.fetchone():
                print(f"{day}: already generated, skipping")
                return

            cur.execute("SELECT COUNT(*) FROM customers")
            if cur.fetchone()[0] == 0:
                customers, products = rows.bootstrap_rows(day - dt.timedelta(days=1))
                insert(cur, "customers", customers)
                insert(cur, "products", products)
                print(f"bootstrap: {len(customers)} customers, {len(products)} products")

            # 1. Payments held back from yesterday's orders arrive today.
            cur.execute(
                """
                SELECT o.order_id, SUM(ABS(oi.qty) * oi.unit_price)
                FROM orders o
                JOIN order_items oi ON oi.order_id = o.order_id
                WHERE o.order_ts >= %s AND o.order_ts < %s
                  AND NOT EXISTS (SELECT 1 FROM payments p WHERE p.order_id = o.order_id)
                GROUP BY o.order_id
                ORDER BY o.order_id
                """,
                (day - dt.timedelta(days=1), day),
            )
            unpaid = [(order_id, Decimal(total)) for order_id, total in cur.fetchall()]
            late = rows.late_payments(day, next_id(cur, "payments", "payment_id"), unpaid)
            insert(cur, "payments", late)

            # 2. Some customers move city or change tier.
            cur.execute("SELECT customer_id, city, tier FROM customers ORDER BY customer_id")
            changes = rows.customer_changes(day, cur.fetchall())
            for c in changes:
                cur.execute(
                    "UPDATE customers SET city = %s, tier = %s, updated_at = %s WHERE customer_id = %s",
                    (c["city"], c["tier"], c["updated_at"], c["customer_id"]),
                )

            # 3. A few prices change.
            cur.execute("SELECT product_id, price FROM products ORDER BY product_id")
            price_moves = rows.price_changes(day, cur.fetchall())
            for p in price_moves:
                cur.execute(
                    "UPDATE products SET price = %s, updated_at = %s WHERE product_id = %s",
                    (p["price"], p["updated_at"], p["product_id"]),
                )

            # 4. New customers sign up.
            signups = rows.new_customers(day, next_id(cur, "customers", "customer_id"))
            insert(cur, "customers", signups)

            # 5. New orders, items and on-time payments.
            cur.execute("SELECT customer_id FROM customers ORDER BY customer_id")
            customer_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT product_id, price FROM products ORDER BY product_id")
            prices = dict(cur.fetchall())
            ids = {
                "order": next_id(cur, "orders", "order_id"),
                "order_item": next_id(cur, "order_items", "order_item_id"),
                "payment": next_id(cur, "payments", "payment_id"),
            }

            # 6. Status moves for orders placed before today (decided before today's orders exist).
            cur.execute(
                "SELECT order_id, status FROM orders WHERE status IN ('placed', 'shipped') "
                "AND order_ts < %s ORDER BY order_id",
                (day,),
            )
            open_orders = cur.fetchall()
            cur.execute(
                "SELECT order_id FROM orders WHERE status = 'delivered' AND updated_at >= %s "
                "ORDER BY order_id",
                (day - dt.timedelta(days=10),),
            )
            delivered = [r[0] for r in cur.fetchall()]

            orders, items, payments = rows.new_orders(day, ids, customer_ids, prices)
            insert(cur, "orders", orders)
            insert(cur, "order_items", items)
            insert(cur, "payments", payments)

            moves = rows.status_moves(day, open_orders, delivered)
            for m in moves:
                cur.execute(
                    "UPDATE orders SET status = %s, updated_at = %s WHERE order_id = %s",
                    (m["status"], m["updated_at"], m["order_id"]),
                )

            cur.execute(
                "INSERT INTO generated_days (day, orders_created) VALUES (%s, %s)",
                (day, len(orders)),
            )
            print(
                f"{day}: {len(orders)} orders, {len(items)} items, {len(payments) + len(late)} payments "
                f"({len(late)} late), {len(signups)} new customers, {len(changes)} customer changes, "
                f"{len(price_moves)} price changes, {len(moves)} status moves"
            )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate shop activity for one or more days.")
    parser.add_argument("--date", type=dt.date.fromisoformat, help="a single day, YYYY-MM-DD")
    parser.add_argument("--start", type=dt.date.fromisoformat, help="first day of a range")
    parser.add_argument("--end", type=dt.date.fromisoformat, help="last day of a range (inclusive)")
    args = parser.parse_args()
    if args.date:
        start = end = args.date
    elif args.start and args.end:
        start, end = args.start, args.end
    else:
        parser.error("give --date, or both --start and --end")

    import psycopg2
    from dotenv import load_dotenv

    load_dotenv()
    conn = psycopg2.connect("")  # reads PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE
    try:
        for day in daterange(start, end):
            run_day(conn, day)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
