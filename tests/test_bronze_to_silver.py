"""Each test builds a tiny bronze table by hand and checks one rule of spark/bronze_to_silver.py."""

import datetime as dt
from decimal import Decimal

from spark.bronze_to_silver import split

D1, D2 = dt.date(2026, 12, 1), dt.date(2026, 12, 2)
T1 = dt.datetime(2026, 12, 1, 10, 0, 0)
T2 = dt.datetime(2026, 12, 1, 18, 30, 0)

CUSTOMERS = ("customer_id bigint, name string, email string, city string, tier string, "
             "created_at timestamp, updated_at timestamp, dt date")
ORDERS = "order_id bigint, customer_id bigint, order_ts timestamp, status string, updated_at timestamp, dt date"
ITEMS = "order_item_id bigint, order_id bigint, product_id bigint, qty int, unit_price decimal(10,2), dt date"
PAYMENTS = ("payment_id bigint, order_id bigint, method string, amount decimal(10,2), "
            "paid_ts timestamp, updated_at timestamp, dt date")


def run_split(spark, table, schema, rows):
    """Returns (silver rows, {key: reason} for quarantined rows) and checks nothing went missing."""
    bronze = spark.createDataFrame(rows, schema)
    silver, quarantine = split(bronze, table)
    silver_rows, quarantine_rows = silver.collect(), quarantine.collect()
    assert len(silver_rows) + len(quarantine_rows) == len(rows)  # silver + quarantine = bronze
    key = schema.split()[0]
    return silver_rows, {r[key]: r["reason"] for r in quarantine_rows}


def test_email_is_trimmed_and_lowercased_and_blank_becomes_null(spark):
    rows = [
        (1, "Aarav Sharma", "  Aarav.Sharma1@Example.COM ", "Pune", "gold", T1, T1, D1),
        (2, "Diya Rao", "   ", "Delhi", "standard", T1, T1, D1),
        (3, "Kabir Khan", None, "Kochi", "silver", T1, T1, D1),
    ]
    silver, quarantined = run_split(spark, "customers", CUSTOMERS, rows)
    emails = {r["customer_id"]: r["email"] for r in silver}
    assert emails == {1: "aarav.sharma1@example.com", 2: None, 3: None}
    assert quarantined == {}  # a missing email is kept: it is allowed to be empty


def test_bad_qty_goes_to_quarantine(spark):
    rows = [
        (1, 10, 100, 2, Decimal("499.00"), D1),
        (2, 10, 101, 0, Decimal("899.00"), D1),
        (3, 11, 102, -1, Decimal("199.00"), D1),
    ]
    silver, quarantined = run_split(spark, "order_items", ITEMS, rows)
    assert [r["order_item_id"] for r in silver] == [1]
    assert quarantined == {2: "bad_qty", 3: "bad_qty"}


def test_missing_key_goes_to_quarantine(spark):
    rows = [
        (1, 7, T1, "placed", T1, D1),
        (2, None, T1, "placed", T1, D1),  # order with no customer
    ]
    silver, quarantined = run_split(spark, "orders", ORDERS, rows)
    assert [r["order_id"] for r in silver] == [1]
    assert quarantined == {2: "missing_key"}


def test_duplicate_payment_event_keeps_the_first_payment(spark):
    rows = [
        (1, 50, "upi", Decimal("1299.00"), T1, T1, D1),
        (2, 50, "upi", Decimal("1299.00"), T1, T1, D1),  # same event sent again
        (3, 51, "card", Decimal("499.00"), T2, T2, D1),
    ]
    silver, quarantined = run_split(spark, "payments", PAYMENTS, rows)
    assert sorted(r["payment_id"] for r in silver) == [1, 3]
    assert quarantined == {2: "duplicate_payment_event"}


def test_newest_copy_of_a_key_wins_within_a_date(spark):
    rows = [
        (5, 7, T1, "placed", T1, D1),
        (5, 7, T1, "shipped", T2, D1),  # same order, changed later the same day
    ]
    bronze = spark.createDataFrame(rows, ORDERS)
    silver, quarantine = split(bronze, "orders")
    assert [(r["order_id"], r["status"]) for r in silver.collect()] == [(5, "shipped")]
    assert [(r["status"], r["reason"]) for r in quarantine.collect()] == [("placed", "older_version")]


def test_same_key_on_two_dates_is_kept_on_both(spark):
    rows = [
        (5, 7, T1, "placed", T1, D1),
        (5, 7, T1, "shipped", T2, D2),
    ]
    silver, quarantined = run_split(spark, "orders", ORDERS, rows)
    assert sorted((r["dt"], r["status"]) for r in silver) == [(D1, "placed"), (D2, "shipped")]
    assert quarantined == {}


def test_types_are_cast_to_the_silver_schema(spark):
    rows = [(1, 10, 100, 2, Decimal("499.00"), D1)]
    silver, _ = split(spark.createDataFrame(rows, ITEMS), "order_items")
    types = dict(silver.dtypes)
    assert types == {
        "order_item_id": "bigint", "order_id": "bigint", "product_id": "bigint",
        "qty": "int", "unit_price": "decimal(10,2)", "dt": "date",
    }
