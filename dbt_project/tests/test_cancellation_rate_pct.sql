-- Test: cancellation_rate_pct must be in [0,100] for the funnel
select cafe_id, cancellation_rate_pct
from {{ ref('kpi_cancellation_funnel') }}
where cancellation_rate_pct < 0 or cancellation_rate_pct > 100
