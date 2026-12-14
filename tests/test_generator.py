import datetime as dt
from decimal import Decimal

from generator import rows

DAY = dt.date(2026, 12, 1)


def setup_state():
    customers, products = rows.bootstrap_rows(DAY - dt.timedelta(days=1))
    customer_ids = [c["customer_id"] for c in customers]
    prices = {p["product_id"]: p["price"] for p in products}
    ids = {"order": 1, "order_item": 1, "payment": 1}
    return customers, products, customer_ids, prices, ids


def test_same_date_gives_same_rows():
    _, _, customer_ids, prices, ids = setup_state()
    first = rows.new_orders(DAY, ids, customer_ids, prices)
    second = rows.new_orders(DAY, ids, customer_ids, prices)
    assert first == second


def test_different_dates_give_different_rows():
    _, _, customer_ids, prices, ids = setup_state()
    a = rows.new_orders(DAY, ids, customer_ids, prices)
    b = rows.new_orders(DAY + dt.timedelta(days=1), ids, customer_ids, prices)
    assert a != b


def test_orders_fall_on_their_day_with_sensible_counts():
    _, _, customer_ids, prices, ids = setup_state()
    orders, items, payments = rows.new_orders(DAY, ids, customer_ids, prices)
    assert 450 <= len(orders) <= 550
    assert all(o["order_ts"].date() == DAY for o in orders)
    assert all(p["paid_ts"].date() == DAY for p in payments)
    assert {i["order_id"] for i in items} == {o["order_id"] for o in orders}
    # ids are consecutive and unique
    assert [o["order_id"] for o in orders] == list(range(1, len(orders) + 1))
    assert len({p["payment_id"] for p in payments}) == len(payments)


def test_payment_amount_matches_items():
    _, _, customer_ids, prices, ids = setup_state()
    _, items, payments = rows.new_orders(DAY, ids, customer_ids, prices)
    totals = {}
    for i in items:
        totals[i["order_id"]] = totals.get(i["order_id"], Decimal("0")) + abs(i["qty"]) * i["unit_price"]
    for p in payments:
        assert p["amount"] == totals[p["order_id"]]


def test_some_payments_are_held_back_and_some_duplicated():
    """Over a month, late and duplicate payments both show up, at small rates."""
    _, _, customer_ids, prices, ids = setup_state()
    orders_total = late = duplicates = 0
    for offset in range(30):
        day = DAY + dt.timedelta(days=offset)
        orders, _, payments = rows.new_orders(day, ids, customer_ids, prices)
        paid = [p["order_id"] for p in payments]
        orders_total += len(orders)
        late += len({o["order_id"] for o in orders} - set(paid))
        duplicates += len(paid) - len(set(paid))
    assert 0.01 < late / orders_total < 0.06
    assert 0.002 < duplicates / orders_total < 0.03


def test_bad_rows_exist_but_are_rare():
    _, _, customer_ids, prices, ids = setup_state()
    bad = total = 0
    missing_email = signups = 0
    for offset in range(30):
        day = DAY + dt.timedelta(days=offset)
        _, items, _ = rows.new_orders(day, ids, customer_ids, prices)
        bad += sum(1 for i in items if i["qty"] <= 0)
        total += len(items)
        new = rows.new_customers(day, 10_000)
        signups += len(new)
        missing_email += sum(1 for c in new if c["email"] is None)
    assert 0 < bad / total < 0.01
    assert 0 < missing_email / signups < 0.15


def test_status_moves_only_go_forward():
    open_orders = [(i, "placed" if i % 2 else "shipped") for i in range(1, 1001)]
    moves = rows.status_moves(DAY, open_orders, recently_delivered=list(range(2001, 2501)))
    before = dict(open_orders)
    allowed = {"placed": {"shipped", "cancelled"}, "shipped": {"delivered"}}
    for m in moves:
        if m["order_id"] in before:
            assert m["status"] in allowed[before[m["order_id"]]]
        else:
            assert m["status"] == "returned"
    moved_open = sum(1 for m in moves if m["order_id"] in before)
    assert 0.12 < moved_open / len(open_orders) < 0.28


def test_late_payments_land_on_the_day():
    unpaid = [(5, Decimal("999.00")), (9, Decimal("1498.00"))]
    late = rows.late_payments(DAY, 100, unpaid)
    assert [p["payment_id"] for p in late] == [100, 101]
    assert [p["amount"] for p in late] == [Decimal("999.00"), Decimal("1498.00")]
    assert all(p["paid_ts"].date() == DAY for p in late)
