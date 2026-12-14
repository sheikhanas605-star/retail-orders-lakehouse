-- Source database for a made-up online fashion store.
-- Runs once, when the Postgres container starts with an empty volume.
-- IDs are plain BIGINTs assigned by the generator, so a given date always produces the same rows.

CREATE TABLE customers (
    customer_id BIGINT PRIMARY KEY,
    name        TEXT      NOT NULL,
    email       TEXT,                       -- nullable on purpose: some rows arrive without one
    city        TEXT      NOT NULL,
    tier        TEXT      NOT NULL,         -- standard / silver / gold; changes over time (SCD Type 2 later)
    created_at  TIMESTAMP NOT NULL,
    updated_at  TIMESTAMP NOT NULL
);

CREATE TABLE products (
    product_id  BIGINT PRIMARY KEY,
    name        TEXT          NOT NULL,
    category    TEXT          NOT NULL,
    brand       TEXT          NOT NULL,
    price       NUMERIC(10,2) NOT NULL,     -- changes now and then
    created_at  TIMESTAMP     NOT NULL,
    updated_at  TIMESTAMP     NOT NULL
);

CREATE TABLE orders (
    order_id    BIGINT PRIMARY KEY,
    customer_id BIGINT    NOT NULL REFERENCES customers (customer_id),
    order_ts    TIMESTAMP NOT NULL,
    status      TEXT      NOT NULL CHECK (status IN ('placed', 'shipped', 'delivered', 'cancelled', 'returned')),
    updated_at  TIMESTAMP NOT NULL
);

-- Written once, with its order, so it has no updated_at.
-- No CHECK on qty: the generator slips in a few bad rows for the pipeline to catch.
CREATE TABLE order_items (
    order_item_id BIGINT PRIMARY KEY,
    order_id      BIGINT        NOT NULL REFERENCES orders (order_id),
    product_id    BIGINT        NOT NULL REFERENCES products (product_id),
    qty           INTEGER       NOT NULL,
    unit_price    NUMERIC(10,2) NOT NULL
);

CREATE TABLE payments (
    payment_id  BIGINT PRIMARY KEY,
    order_id    BIGINT        NOT NULL REFERENCES orders (order_id),
    method      TEXT          NOT NULL,
    amount      NUMERIC(10,2) NOT NULL,
    paid_ts     TIMESTAMP     NOT NULL,
    updated_at  TIMESTAMP     NOT NULL
);

CREATE INDEX idx_customers_updated_at ON customers (updated_at);
CREATE INDEX idx_products_updated_at  ON products (updated_at);
CREATE INDEX idx_orders_updated_at    ON orders (updated_at);
CREATE INDEX idx_orders_order_ts      ON orders (order_ts);
CREATE INDEX idx_order_items_order_id ON order_items (order_id);
CREATE INDEX idx_payments_updated_at  ON payments (updated_at);
CREATE INDEX idx_payments_order_id    ON payments (order_id);

-- Days the generator has already produced. A day listed here is skipped, so reruns add nothing.
CREATE TABLE generated_days (
    day            DATE PRIMARY KEY,
    orders_created INTEGER   NOT NULL,
    generated_at   TIMESTAMP NOT NULL DEFAULT now()
);

-- One row per table per extract date: the exact time window that date pulled.
-- A rerun of the same date reuses its window, so it writes the same rows again.
CREATE TABLE etl_watermarks (
    table_name   TEXT      NOT NULL,
    run_date     DATE      NOT NULL,
    low_ts       TIMESTAMP NOT NULL,        -- inclusive
    high_ts      TIMESTAMP NOT NULL,        -- exclusive
    row_count    INTEGER   NOT NULL,
    extracted_at TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (table_name, run_date)
);
