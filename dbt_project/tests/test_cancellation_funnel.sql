-- Test: cancellation funnel dropoff percentages should be between 0 and 100
select cafe_id, dropoff_created_to_paid_pct, dropoff_paid_to_preparing_pct, dropoff_preparing_to_ready_pct
from {{ ref('kpi_cancellation_funnel') }}
where dropoff_created_to_paid_pct < 0 or dropoff_created_to_paid_pct > 100
   or dropoff_paid_to_preparing_pct < 0 or dropoff_paid_to_preparing_pct > 100
   or dropoff_preparing_to_ready_pct < 0 or dropoff_preparing_to_ready_pct > 100
