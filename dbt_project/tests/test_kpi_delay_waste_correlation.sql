-- Test: correlation coefficient should be in [-1, 1]
select cafe_id, correlation_coefficient
from {{ ref('kpi_delay_deficit_correlation') }}
where correlation_coefficient < -1 or correlation_coefficient > 1
