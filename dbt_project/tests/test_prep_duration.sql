-- Test: prep_duration must be non-negative
select order_lifecycle_sk, order_id, prep_started_at, prep_finished_at, prep_duration_min
from {{ ref('fact_order_lifecycle') }}
where prep_duration_min < 0
