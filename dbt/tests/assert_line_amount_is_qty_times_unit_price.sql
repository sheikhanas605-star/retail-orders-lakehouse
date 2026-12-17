-- Fails if any order line's amount is not qty x unit price.
select order_item_id, qty, unit_price, line_amount
from {{ ref('fct_order_items') }}
where line_amount <> qty * unit_price
