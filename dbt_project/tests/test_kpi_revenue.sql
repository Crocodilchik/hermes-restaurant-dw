-- Test: KPI revenue: net_revenue must be >= 0, margin_pct sensible
select report_date, cafe_id, net_revenue, total_cogs, margin_pct
from {{ ref('kpi_revenue_with_cogs') }}
where net_revenue < 0 or margin_pct > 100 or margin_pct < -100
