{{ config(
    materialized='incremental',
    unique_key='movement_sk'
) }}

-- fact_inventory_movements: Transactional — one row per inventory movement
select
    cast('0x' || substr(md5(
        coalesce(cast(im.movement_id as varchar), 'NULL') || '_' ||
        coalesce(cast(im.event_time as varchar), 'NULL')
    ), 1, 15) as ubigint) as movement_sk,
    im.movement_id,
    im.cafe_id,
    im.ingredient_id,
    dd.date_sk,
    coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk,
    coalesce(di_pit.ingredient_sk, di_cur.ingredient_sk) as ingredient_sk,
    im.movement_type,
    im.quantity,
    im.order_line_id,
    im.reference_id,
    im.event_time as created_at
from {{ ref('stg_inventory_movements') }} im
left join {{ ref('dim_date') }} dd on dd.formal_date = im.event_time::date
left join {{ ref('dim_cafe') }} dc_pit
    on dc_pit.cafe_id = im.cafe_id
    and dc_pit.valid_from <= im.event_time
    and (dc_pit.valid_to is null or dc_pit.valid_to > im.event_time)
left join {{ ref('dim_cafe') }} dc_cur
    on dc_cur.cafe_id = im.cafe_id
    and dc_cur.is_current
    and dc_pit.cafe_sk is null
left join {{ ref('dim_ingredient') }} di_pit
    on di_pit.ingredient_id = im.ingredient_id
    and di_pit.valid_from <= im.event_time
    and (di_pit.valid_to is null or di_pit.valid_to > im.event_time)
left join {{ ref('dim_ingredient') }} di_cur
    on di_cur.ingredient_id = im.ingredient_id
    and di_cur.is_current
    and di_pit.ingredient_sk is null
{% if is_incremental() %}
where im.event_time > (select max(created_at) from {{ this }})
{% endif %}
