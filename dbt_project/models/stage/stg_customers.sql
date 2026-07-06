-- Staging: customers from Silver Iceberg
select
    customer_id::varchar as customer_id,
    name::varchar as name,
    email::varchar as email,
    phone::varchar as phone,
    loyalty_tier::varchar as loyalty_tier,
    try_cast(created_at as timestamp) as created_at,
    try_cast(updated_at as timestamp) as updated_at,
    coalesce(try_cast(created_at as timestamp), current_timestamp) as valid_from
from {{ silver_source('dim_customer') }}
