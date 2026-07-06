-- Staging: ingredients from Silver Iceberg (SCD2)
-- QUALIFY safety net: DuckDB read_parquet glob may pick up orphan files from old
-- Iceberg snapshots that haven't been physically garbage-collected on MinIO.
-- This is NOT redundant SCD2 — it's a data-quality guard against Silver artifacts.
select
    ingredient_id::bigint as ingredient_id,
    name::varchar as name,
    unit::varchar as unit,
    try_cast(default_cost_per_unit as decimal(10,4)) as default_cost_per_unit,
    try_cast(default_shelf_life_days as integer) as default_shelf_life_days,
    try_cast(valid_from as timestamp) as valid_from,
    try_cast(valid_to as timestamp) as valid_to,
    is_current::boolean as is_current
from {{ silver_source('dim_ingredient') }}
qualify row_number() over (
    partition by ingredient_id, valid_from
    order by is_current desc, valid_to nulls last
) = 1
