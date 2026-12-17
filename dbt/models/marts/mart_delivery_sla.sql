-- Delivery speed by the day orders were placed. The source keeps only the time of the
-- latest status change, so delivery time = updated_at of orders whose status is
-- 'delivered' now (an order returned later no longer shows when it was delivered).
select
    order_date,
    count(*) as orders,
    count(*) filter (where status = 'delivered') as delivered_orders,
    round(avg(datediff('hour', order_ts, updated_at) / 24.0) filter (where status = 'delivered'), 1)
        as avg_days_to_deliver,
    round(
        100.0 * count(*) filter (where status = 'delivered' and updated_at <= order_ts + interval 7 day)
        / nullif(count(*) filter (where status = 'delivered'), 0),
        1
    ) as pct_delivered_within_7_days
from {{ ref('stg_orders') }}
group by order_date
order by order_date
