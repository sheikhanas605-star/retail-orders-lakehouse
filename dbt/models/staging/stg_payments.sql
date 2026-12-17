-- One row per payment. Duplicate payment events were already quarantined in silver.
select
    payment_id,
    order_id,
    method,
    amount,
    paid_ts,
    cast(paid_ts as date) as paid_date,
    updated_at
from {{ source('silver', 'payments') }}
qualify row_number() over (partition by payment_id order by updated_at desc, dt desc) = 1
