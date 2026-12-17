-- Lifetime value per customer: what each customer has spent on non-cancelled orders,
-- with their current city and tier. Customers with no orders show 0.
with order_totals as (
    select
        o.order_id,
        o.customer_id,
        o.order_date,
        sum(f.line_amount) as order_amount
    from {{ ref('stg_orders') }} as o
    inner join {{ ref('fct_order_items') }} as f on f.order_id = o.order_id
    where o.status <> 'cancelled'
    group by o.order_id, o.customer_id, o.order_date
)

select
    c.customer_id,
    c.name,
    c.city,
    c.tier,
    count(t.order_id) as orders,
    coalesce(sum(t.order_amount), 0) as lifetime_revenue,
    min(t.order_date) as first_order_date,
    max(t.order_date) as last_order_date
from {{ ref('dim_customer') }} as c
left join order_totals as t on t.customer_id = c.customer_id
where c.is_current
group by c.customer_id, c.name, c.city, c.tier
