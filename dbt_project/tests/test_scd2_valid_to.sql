-- Test: SCD2 valid_to must be NULL or > valid_from
select cafe_sk, cafe_id, valid_from, valid_to
from {{ ref('dim_cafe') }}
where valid_to is not null and valid_to <= valid_from
