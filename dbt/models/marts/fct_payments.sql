-- Fact table. Grain: one row per payment.
select
    p.payment_id,
    p.order_id,
    o.customer_id,
    p.method,
    p.amount,
    p.paid_ts,
    cast(strftime(p.paid_date, '%Y%m%d') as integer) as paid_date_key
from {{ ref('stg_payments') }} as p
inner join {{ ref('stg_orders') }} as o on o.order_id = p.order_id
