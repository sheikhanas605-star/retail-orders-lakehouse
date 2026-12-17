-- One row per order line. Items never change, so the latest dt is simply the only one.
-- unit_price is the price at the time of sale, not the product's current price.
select
    order_item_id,
    order_id,
    product_id,
    qty,
    unit_price,
    qty * unit_price as line_amount,
    dt
from {{ source('silver', 'order_items') }}
qualify row_number() over (partition by order_item_id order by dt desc) = 1
