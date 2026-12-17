-- Fact table. Grain: one row per order line.
-- Incremental: after the first build, each run reprocesses only the newest silver dates,
-- with a one-day lookback in case a late file arrived, and replaces those rows by
-- order_item_id (delete+insert). Order status is not stored here because it changes
-- after the sale; marts take it from stg_orders.
{{ config(materialized='incremental', unique_key='order_item_id', incremental_strategy='delete+insert') }}

select
    i.order_item_id,
    i.order_id,
    o.customer_id,
    c.customer_key,
    i.product_id,
    cast(strftime(o.order_date, '%Y%m%d') as integer) as order_date_key,
    o.order_ts,
    i.qty,
    i.unit_price,
    i.line_amount,
    i.dt
from {{ ref('stg_order_items') }} as i
inner join {{ ref('stg_orders') }} as o on o.order_id = i.order_id
left join {{ ref('dim_customer') }} as c
    on c.customer_id = o.customer_id
    and o.order_ts >= c.valid_from
    and o.order_ts < c.valid_to
{% if is_incremental() %}
where i.dt >= (select max(dt) - interval 1 day from {{ this }})
{% endif %}
