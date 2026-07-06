-- Staging: menu_items from Silver Iceberg (SCD2)
-- QUALIFY safety net: DuckDB read_parquet glob may pick up orphan files from old
-- Iceberg snapshots that haven't been physically garbage-collected on MinIO.
-- This is NOT redundant SCD2 — it's a data-quality guard against Silver artifacts.
select
    item_id::bigint as item_id,
    name::varchar as name,
    category_id::bigint as category_id,
    try_cast(selling_price as decimal(10,2)) as selling_price,
    is_active::varchar as is_active,
    try_cast(valid_from as timestamp) as valid_from,
    try_cast(valid_to as timestamp) as valid_to,
    is_current::boolean as is_current
from {{ silver_source('dim_menu_item') }}
qualify row_number() over (
    partition by item_id, valid_from
    order by is_current desc, valid_to nulls last
) = 1
