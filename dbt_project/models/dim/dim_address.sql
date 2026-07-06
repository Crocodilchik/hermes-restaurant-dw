-- dim_address: SCD Type 2 with surrogate key
select
    {{ surrogate_key('address_id', 'valid_from') }} as address_sk,
    address_id,
    address_text,
    valid_from,
    lead(valid_from) over (
        partition by address_id
        order by valid_from
    ) as valid_to,
    (lead(valid_from) over (
        partition by address_id
        order by valid_from
    ) is null) as is_current
from {{ ref('stg_customer_addresses') }}
