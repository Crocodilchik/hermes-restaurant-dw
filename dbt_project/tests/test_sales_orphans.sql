-- Test: every sale should have a valid order_id in stg_orders
select fs.order_id
from {{ ref('fact_sales') }} fs
left join {{ ref('stg_orders') }} o on fs.order_id = o.order_id
where o.order_id is null
