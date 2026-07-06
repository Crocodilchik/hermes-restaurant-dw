-- dim_customer: SCD Type 2 with surrogate key
select
    {{ surrogate_key('customer_id', 'valid_from') }} as cust_sk,
    customer_id,
    name,
    email,
    loyalty_tier,
    valid_from,
    lead(valid_from) over (
        partition by customer_id
        order by valid_from
    ) as valid_to,
    (lead(valid_from) over (
        partition by customer_id
        order by valid_from
    ) is null) as is_current
from {{ ref('stg_customers') }}
