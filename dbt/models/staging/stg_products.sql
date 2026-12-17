-- One row per product, with its current price.
select
    product_id,
    name,
    category,
    brand,
    price,
    created_at,
    updated_at
from {{ source('silver', 'products') }}
qualify row_number() over (partition by product_id order by updated_at desc, dt desc) = 1
