-- Test: fact_inventory_balance closing_balance = opening_balance + received - used - wasted + adjustment
select balance_sk, opening_balance, closing_balance, received_qty, used_qty, wasted_qty, adjustment_qty
from {{ ref('fact_inventory_balance') }}
where abs(closing_balance - (opening_balance + received_qty - used_qty - wasted_qty + adjustment_qty)) > 0.01
