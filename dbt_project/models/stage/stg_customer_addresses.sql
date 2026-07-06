-- Staging: customer_addresses from Silver Iceberg
select
    address_id::varchar as address_id,
    customer_id::varchar as customer_id,
    address_text::varchar as address_text,
    is_default::varchar as is_default,
    try_cast(created_at as timestamp) as created_at,
    coalesce(try_cast(created_at as timestamp), current_timestamp) as valid_from
from {{ silver_source('dim_address') }}
