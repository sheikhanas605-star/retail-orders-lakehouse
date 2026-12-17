-- Bad quantities must have been quarantined in silver, never reach the fact table.
select order_item_id, qty
from {{ ref('fct_order_items') }}
where qty <= 0
