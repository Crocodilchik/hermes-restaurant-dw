-- Staging: order_lines from Silver Iceberg
select
    line_id::varchar as line_id,
    order_id::varchar as order_id,
    item_id::bigint as item_id,
    try_cast(base_price as decimal(10,2)) as base_price,
    try_cast(discount_pct as decimal(5,2)) as discount_pct,
    coalesce(
        try_cast(final_price as decimal(10,2)),
        round(
            try_cast(base_price as decimal(10,2)) * (1.0 - coalesce(try_cast(discount_pct as decimal(5,2)), 0) / 100.0),
            2
        )
    ) as final_price,
    quantity::bigint as quantity,
    try_cast(created_at as timestamp) as event_time
from {{ silver_source('order_lines') }}
where line_id is not null
  and item_id is not null
  and item_id in (select item_id from {{ ref('stg_menu_items') }})
qualify row_number() over (partition by line_id order by event_time desc) = 1
