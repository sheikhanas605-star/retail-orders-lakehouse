"""Pure row-building functions for the shop data generator.

Nothing here touches the database, so it can be unit tested. Every function takes a
random.Random seeded from the date, so the same date and the same starting state
always produce the same rows.
"""

from __future__ import annotations

import datetime as dt
import random
from decimal import ROUND_HALF_UP, Decimal

CITIES = [
    "Bengaluru", "Hyderabad", "Mumbai", "Delhi", "Pune", "Chennai",
    "Kolkata", "Ahmedabad", "Jaipur", "Kochi", "Lucknow", "Indore",
]
TIERS = ["standard", "silver", "gold"]
TIER_WEIGHTS = [0.75, 0.18, 0.07]
FIRST_NAMES = [
    "Aarav", "Vivaan", "Aditya", "Ishaan", "Kabir", "Rohan", "Arjun", "Zaid",
    "Ananya", "Diya", "Saanvi", "Meera", "Aisha", "Kavya", "Riya", "Sara",
]
LAST_NAMES = [
    "Sharma", "Verma", "Iyer", "Reddy", "Khan", "Patel", "Nair", "Das",
    "Gupta", "Singh", "Rao", "Shaikh", "Menon", "Joshi", "Bose", "Mehta",
]
# Invented brands, so the data never looks like a real company's.
BRANDS = ["Northloom", "Kora", "Saffron Lane", "Bluepeak", "Urbanthread", "Mitti & Co"]
CATEGORIES = {  # category: (min price, max price) in rupees
    "tops": (399, 1499),
    "dresses": (899, 3499),
    "jeans": (999, 2999),
    "shoes": (1299, 4999),
    "accessories": (199, 1299),
}
PAYMENT_METHODS = ["upi", "card", "wallet", "netbanking", "cod"]

BOOTSTRAP_CUSTOMERS = 2000
BOOTSTRAP_PRODUCTS = 300
ORDERS_PER_DAY = (450, 550)
NEW_CUSTOMERS_PER_DAY = (10, 20)

P_MISSING_EMAIL = 0.05       # of new customers
P_BAD_QTY = 0.003            # of order items: qty 0 or negative
P_PAYMENT_LATE = 0.03        # of new orders: payment arrives with the next day's run
P_DUPLICATE_PAYMENT = 0.01   # of payments: the same event sent twice
P_STATUS_MOVE = 0.20         # of open orders: move one status forward each day
P_CANCEL = 0.05              # of placed orders that move: cancelled instead of shipped
P_RETURN = 0.01              # of recently delivered orders: returned
P_CUSTOMER_CHANGE = 0.01     # of customers: new city or tier
PRICE_CHANGES_PER_DAY = (2, 6)

CENT = Decimal("0.01")


def day_rng(day: dt.date, purpose: str) -> random.Random:
    """A random generator that depends only on the date and what it is used for."""
    return random.Random(f"{purpose}:{day.isoformat()}")


def ts_on(day: dt.date, rng: random.Random, start_hour: int = 0, end_hour: int = 24) -> dt.datetime:
    """A random timestamp on `day`, to the second, between the two hours."""
    seconds = rng.randrange(start_hour * 3600, end_hour * 3600)
    return dt.datetime.combine(day, dt.time.min) + dt.timedelta(seconds=seconds)


def money(value: float | Decimal) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def make_customer(customer_id: int, ts: dt.datetime, rng: random.Random, allow_missing_email: bool) -> dict:
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    email = f"{first}.{last}{customer_id}@example.com".lower()
    if allow_missing_email and rng.random() < P_MISSING_EMAIL:
        email = None
    return {
        "customer_id": customer_id,
        "name": f"{first} {last}",
        "email": email,
        "city": rng.choice(CITIES),
        "tier": rng.choices(TIERS, TIER_WEIGHTS)[0],
        "created_at": ts,
        "updated_at": ts,
    }


def bootstrap_rows(day: dt.date) -> tuple[list[dict], list[dict]]:
    """Starting customers and products, all stamped on `day` (the day before the first run)."""
    rng = day_rng(day, "bootstrap")
    customers = [
        make_customer(cid, ts_on(day, rng), rng, allow_missing_email=False)
        for cid in range(1, BOOTSTRAP_CUSTOMERS + 1)
    ]
    products = []
    for pid in range(1, BOOTSTRAP_PRODUCTS + 1):
        category = rng.choice(list(CATEGORIES))
        low, high = CATEGORIES[category]
        brand = rng.choice(BRANDS)
        ts = ts_on(day, rng)
        products.append({
            "product_id": pid,
            "name": f"{brand} {category.rstrip('s').title()} {pid:03d}",
            "category": category,
            "brand": brand,
            "price": money(rng.randrange(low, high, 50) - 1),  # prices end in 49 or 99
            "created_at": ts,
            "updated_at": ts,
        })
    return customers, products


def new_customers(day: dt.date, next_id: int) -> list[dict]:
    rng = day_rng(day, "new-customers")
    count = rng.randint(*NEW_CUSTOMERS_PER_DAY)
    return [
        make_customer(next_id + i, ts_on(day, rng), rng, allow_missing_email=True)
        for i in range(count)
    ]


def customer_changes(day: dt.date, customers: list[tuple[int, str, str]]) -> list[dict]:
    """About 1% of customers move city or change tier. `customers` = (id, city, tier), sorted by id."""
    rng = day_rng(day, "customer-changes")
    changes = []
    for customer_id, city, tier in customers:
        if rng.random() >= P_CUSTOMER_CHANGE:
            continue
        if rng.random() < 0.5:
            city = rng.choice([c for c in CITIES if c != city])
        else:
            tier = rng.choice([t for t in TIERS if t != tier])
        changes.append({"customer_id": customer_id, "city": city, "tier": tier, "updated_at": ts_on(day, rng)})
    return changes


def price_changes(day: dt.date, products: list[tuple[int, Decimal]]) -> list[dict]:
    """A few products change price by up to 15% either way. `products` = (id, price), sorted by id."""
    rng = day_rng(day, "price-changes")
    count = min(rng.randint(*PRICE_CHANGES_PER_DAY), len(products))
    changes = []
    for product_id, price in sorted(rng.sample(products, count)):
        factor = Decimal(str(round(rng.uniform(0.85, 1.15), 2)))
        changes.append({"product_id": product_id, "price": money(price * factor), "updated_at": ts_on(day, rng)})
    return changes


def new_orders(
    day: dt.date,
    next_ids: dict[str, int],
    customer_ids: list[int],
    prices: dict[int, Decimal],
) -> tuple[list[dict], list[dict], list[dict]]:
    """The day's new orders with their items and on-time payments.

    About 3% of orders get no payment today; their payment arrives with tomorrow's run
    (see late_payments). About 1% of payments are sent twice, as a duplicate event.
    """
    rng = day_rng(day, "orders")
    order_id, item_id, payment_id = next_ids["order"], next_ids["order_item"], next_ids["payment"]
    product_ids = sorted(prices)
    orders, items, payments = [], [], []

    for _ in range(rng.randint(*ORDERS_PER_DAY)):
        order_ts = ts_on(day, rng, 6, 24)
        orders.append({
            "order_id": order_id,
            "customer_id": rng.choice(customer_ids),
            "order_ts": order_ts,
            "status": "placed",
            "updated_at": order_ts,
        })
        total = Decimal("0")
        for product_id in rng.sample(product_ids, rng.choices([1, 2, 3, 4], [0.5, 0.3, 0.15, 0.05])[0]):
            qty = rng.choices([1, 2, 3], [0.8, 0.15, 0.05])[0]
            if rng.random() < P_BAD_QTY:
                qty = rng.choice([0, -1])
            items.append({
                "order_item_id": item_id,
                "order_id": order_id,
                "product_id": product_id,
                "qty": qty,
                "unit_price": prices[product_id],
            })
            total += abs(qty) * prices[product_id]
            item_id += 1

        if rng.random() >= P_PAYMENT_LATE:
            paid_ts = min(order_ts + dt.timedelta(minutes=rng.randint(0, 20)),
                          dt.datetime.combine(day, dt.time(23, 59, 59)))
            payment = {
                "payment_id": payment_id,
                "order_id": order_id,
                "method": rng.choice(PAYMENT_METHODS),
                "amount": money(total),
                "paid_ts": paid_ts,
                "updated_at": paid_ts,
            }
            payments.append(payment)
            payment_id += 1
            if rng.random() < P_DUPLICATE_PAYMENT:
                payments.append({**payment, "payment_id": payment_id})  # same event, sent twice
                payment_id += 1
        order_id += 1

    return orders, items, payments


def late_payments(day: dt.date, next_payment_id: int, unpaid: list[tuple[int, Decimal]]) -> list[dict]:
    """Payments held back from yesterday's orders. `unpaid` = (order_id, order total), sorted by id."""
    rng = day_rng(day, "late-payments")
    rows = []
    for i, (order_id, total) in enumerate(unpaid):
        paid_ts = ts_on(day, rng, 0, 12)
        rows.append({
            "payment_id": next_payment_id + i,
            "order_id": order_id,
            "method": rng.choice(PAYMENT_METHODS),
            "amount": money(total),
            "paid_ts": paid_ts,
            "updated_at": paid_ts,
        })
    return rows


def status_moves(
    day: dt.date,
    open_orders: list[tuple[int, str]],
    recently_delivered: list[int],
) -> list[dict]:
    """About 20% of open orders move one step: placed -> shipped (or cancelled), shipped -> delivered.
    About 1% of orders delivered in the last 10 days are returned.
    """
    rng = day_rng(day, "status")
    moves = []
    for order_id, status in open_orders:
        if rng.random() >= P_STATUS_MOVE:
            continue
        if status == "placed":
            new_status = "cancelled" if rng.random() < P_CANCEL else "shipped"
        else:
            new_status = "delivered"
        moves.append({"order_id": order_id, "status": new_status, "updated_at": ts_on(day, rng)})
    for order_id in recently_delivered:
        if rng.random() < P_RETURN:
            moves.append({"order_id": order_id, "status": "returned", "updated_at": ts_on(day, rng)})
    return moves
