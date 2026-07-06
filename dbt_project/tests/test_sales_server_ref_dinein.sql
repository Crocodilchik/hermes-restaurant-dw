-- Test: Dine-in orders must have valid server_sk referencing dim_employee
select sale_sk, server_sk
from {{ ref('fact_sales') }} fs
left join {{ ref('dim_employee') }} de on fs.server_sk = de.emp_sk
where fs.order_type = 'DINE_IN'
  and fs.server_sk is not null
  and de.emp_sk is null
