-- Staging: inventory_movements from Silver Iceberg
select
    movement_id::bigint as movement_id,
    cafe_id::bigint as cafe_id,
    ingredient_id::bigint as ingredient_id,
    movement_type::varchar as movement_type,
    coalesce(try_cast(quantity as decimal(10,4)), 0) as quantity,
    order_line_id::varchar as order_line_id,
    try_cast(expiration_date as date) as expiration_date,
    reference_id::varchar as reference_id,
    try_cast(created_at as timestamp) as event_time
from {{ silver_source('inventory_movements') }}
where movement_id is not null
qualify row_number() over (partition by movement_id order by event_time desc nulls last) = 1
