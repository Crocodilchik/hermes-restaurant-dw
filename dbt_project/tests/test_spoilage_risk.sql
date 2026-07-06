-- Test: spoilage risk index must be >= 0
select cafe_id, ingredient_id, spoilage_risk_index
from {{ ref('kpi_spoilage_risk') }}
where spoilage_risk_index < 0
