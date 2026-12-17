-- One row per order, with its latest status. order_date is the day it was placed.
select
    order_id,
    customer_id,
    order_ts,
    cast(order_ts as date) as order_date,
    status,
    updated_at
from {{ source('silver', 'orders') }}
qualify row_number() over (partition by order_id order by updated_at desc, dt desc) = 1
