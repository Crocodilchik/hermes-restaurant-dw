-- Staging: categories from Silver Iceberg
select
    category_id::bigint as category_id,
    name::varchar as name
from {{ silver_source('dim_category') }}
