-- Test: margin must equal final_amount - cost_amount (within rounding tolerance)
select sale_sk, final_amount, cost_amount, margin_amount
from {{ ref('fact_sales') }}
where abs(margin_amount - (final_amount - cost_amount)) > 0.02
