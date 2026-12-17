-- One row per product with its current price. The price paid lives on the fact row.
select
    product_id,
    name,
    category,
    brand,
    price as current_price
from {{ ref('stg_products') }}
