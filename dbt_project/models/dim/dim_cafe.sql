-- dim_cafe: SCD Type 2 — valid_to/is_current from Silver SCD2 (no redundant LEAD)
select
    {{ surrogate_key('cafe_id', 'valid_from') }} as cafe_sk,
    cafe_id,
    name,
    city,
    address,
    status,
    valid_from,
    valid_to,
    is_current
from {{ ref('stg_cafes') }}
