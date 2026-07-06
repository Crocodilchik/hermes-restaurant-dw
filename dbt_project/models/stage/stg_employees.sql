-- Staging: employees from Silver Iceberg (SCD2)
-- QUALIFY safety net: DuckDB read_parquet glob may pick up orphan files from old
-- Iceberg snapshots that haven't been physically garbage-collected on MinIO.
-- This is NOT redundant SCD2 — it's a data-quality guard against Silver artifacts.
select
    employee_id::bigint as employee_id,
    full_name::varchar as full_name,
    role::varchar as role,
    cafe_id::bigint as cafe_id,
    status::varchar as status,
    hire_date::varchar as hire_date,
    try_cast(valid_from as timestamp) as valid_from,
    try_cast(valid_to as timestamp) as valid_to,
    is_current::boolean as is_current
from {{ silver_source('dim_employee') }}
qualify row_number() over (
    partition by employee_id, valid_from
    order by is_current desc, valid_to nulls last
) = 1
