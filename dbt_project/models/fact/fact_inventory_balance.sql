{{ config(
    materialized='incremental',
    unique_key='balance_sk'
) }}

-- fact_inventory_balance: Periodic snapshot — daily balance per cafe/ingredient
with movements_daily as (
    select
        event_time::date as snapshot_date,
        cafe_id,
        ingredient_id,
        sum(case when movement_type = 'RECEIPT' then quantity else 0 end) as received_qty,
        sum(case when movement_type = 'USAGE' then abs(quantity) else 0 end) as used_qty,
        sum(case when movement_type = 'WASTE' then abs(quantity) else 0 end) as wasted_qty,
        sum(case when movement_type = 'ADJUSTMENT' then quantity else 0 end) as adjustment_qty
    from {{ ref('stg_inventory_movements') }}
    {% if is_incremental() %}
    where event_time::date > (select max(snapshot_date) from {{ this }})
    {% endif %}
    group by 1, 2, 3
),
running_balance as (
    select
        snapshot_date,
        cafe_id,
        ingredient_id,
        sum(received_qty - used_qty - wasted_qty + adjustment_qty) over (
            partition by cafe_id, ingredient_id
            order by snapshot_date
            rows between unbounded preceding and 1 preceding
        ) as opening_balance,
        sum(received_qty - used_qty - wasted_qty + adjustment_qty) over (
            partition by cafe_id, ingredient_id
            order by snapshot_date
        ) as closing_balance,
        received_qty,
        used_qty,
        wasted_qty,
        adjustment_qty
    from movements_daily
)
select
    {{ surrogate_key("rb.cafe_id::varchar || '_' || rb.ingredient_id::varchar", 'rb.snapshot_date') }} as balance_sk,
    dd.date_sk,
    coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk,
    coalesce(di_pit.ingredient_sk, di_cur.ingredient_sk) as ingredient_sk,
    coalesce(opening_balance, 0) as opening_balance,
    coalesce(closing_balance, 0) as closing_balance,
    received_qty,
    used_qty,
    wasted_qty,
    adjustment_qty,
    snapshot_date
from running_balance rb
left join {{ ref('dim_date') }} dd on dd.formal_date = rb.snapshot_date
left join {{ ref('dim_cafe') }} dc_pit
    on dc_pit.cafe_id = rb.cafe_id
    and dc_pit.valid_from <= rb.snapshot_date
    and (dc_pit.valid_to is null or dc_pit.valid_to > rb.snapshot_date)
left join {{ ref('dim_cafe') }} dc_cur
    on dc_cur.cafe_id = rb.cafe_id
    and dc_cur.is_current
    and dc_pit.cafe_sk is null
left join {{ ref('dim_ingredient') }} di_pit
    on di_pit.ingredient_id = rb.ingredient_id
    and di_pit.valid_from <= rb.snapshot_date
    and (di_pit.valid_to is null or di_pit.valid_to > rb.snapshot_date)
left join {{ ref('dim_ingredient') }} di_cur
    on di_cur.ingredient_id = rb.ingredient_id
    and di_cur.is_current
    and di_pit.ingredient_sk is null
