-- One row per day orders were placed.
-- gross_revenue: every order line of non-cancelled orders, at the price paid.
-- Returned orders still count (refunds are not modelled).
with lines as (
    select f.*, o.order_date, o.status
    from {{ ref('fct_order_items') }} as f
    inner join {{ ref('stg_orders') }} as o on o.order_id = f.order_id
)

select
    order_date,
    count(distinct order_id) as orders,
    count(distinct order_id) filter (where status = 'cancelled') as cancelled_orders,
    sum(qty) filter (where status <> 'cancelled') as units_sold,
    sum(line_amount) filter (where status <> 'cancelled') as gross_revenue,
    round(
        sum(line_amount) filter (where status <> 'cancelled')
        / nullif(count(distinct order_id) filter (where status <> 'cancelled'), 0),
        2
    ) as avg_order_value
from lines
group by order_date
order by order_date
