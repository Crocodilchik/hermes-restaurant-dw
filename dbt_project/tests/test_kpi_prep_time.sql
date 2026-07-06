-- Test: KPI prep_time: avg_prep_time_min must be >= 0
select report_date, cafe_id, avg_prep_time_min
from {{ ref('kpi_prep_time') }}
where avg_prep_time_min < 0
