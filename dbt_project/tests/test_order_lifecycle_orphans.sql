-- Test: every order_id in fact_order_lifecycle should exist in stg_orders
select fol.order_id
from {{ ref('fact_order_lifecycle') }} fol
left join {{ ref('stg_orders') }} o on fol.order_id = o.order_id
where o.order_id is null
