-- Test: bottleneck_pct must be in [0, 100]
select cafe_id, hour_of_day, bottleneck_pct
from {{ ref('kpi_bottleneck_index') }}
where bottleneck_pct < 0 or bottleneck_pct > 100
