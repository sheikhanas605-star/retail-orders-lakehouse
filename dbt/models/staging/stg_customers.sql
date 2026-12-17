-- One row per customer: the newest version across all silver dates.
select
    customer_id,
    name,
    email,
    city,
    tier,
    created_at,
    updated_at
from {{ source('silver', 'customers') }}
qualify row_number() over (partition by customer_id order by updated_at desc, dt desc) = 1
