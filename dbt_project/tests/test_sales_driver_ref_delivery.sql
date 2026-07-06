-- Test: Delivery orders must have valid driver_sk referencing dim_employee
select sale_sk, driver_sk
from {{ ref('fact_sales') }} fs
left join {{ ref('dim_employee') }} de on fs.driver_sk = de.emp_sk
where fs.order_type = 'DELIVERY'
  and fs.driver_sk is not null
  and de.emp_sk is null
