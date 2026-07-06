-- Test: every review should have a valid order_id in stg_orders
select r.order_id
from {{ ref('fact_reviews') }} r
left join {{ ref('stg_orders') }} o on r.order_id = o.order_id
where o.order_id is null
