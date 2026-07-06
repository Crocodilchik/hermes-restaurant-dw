-- KPI 5 (Prescriptive): Spoilage Risk Index per ingredient per cafe
-- SRI = (weighted remaining stock by expiry) / (avg 7-day consumption rate)
-- Trigger: SRI > 0.8 → auto-create promo for dishes with this ingredient
with daily_consumption as (
    select
        coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk,
        coalesce(di_pit.ingredient_sk, di_cur.ingredient_sk) as ingredient_sk,
        im.event_time::date as consumption_date,
        sum(case when im.movement_type = 'USAGE' then abs(im.quantity) else 0 end) as daily_usage
    from {{ ref('stg_inventory_movements') }} im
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
    where im.movement_type = 'USAGE'
      and im.event_time::date >= (select max(event_time::date) from {{ ref('stg_inventory_movements') }}) - interval 7 day
    group by 1, 2, 3
),
avg_consumption as (
    select
        cafe_sk,
        ingredient_sk,
        avg(daily_usage) as avg_7day_usage,
        sum(daily_usage) as total_7day_usage
    from daily_consumption
    group by 1, 2
),
current_stock as (
    select
        coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk,
        coalesce(di_pit.ingredient_sk, di_cur.ingredient_sk) as ingredient_sk,
        sum(case when im.movement_type = 'RECEIPT' then im.quantity
                 when im.movement_type = 'USAGE' then -abs(im.quantity)
                 when im.movement_type = 'WASTE' then -abs(im.quantity)
                 when im.movement_type = 'ADJUSTMENT' then im.quantity
                 else 0 end) as current_balance
    from {{ ref('stg_inventory_movements') }} im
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
    group by 1, 2
),
expiring_soon as (
    select
        coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk,
        coalesce(di_pit.ingredient_sk, di_cur.ingredient_sk) as ingredient_sk,
        sum(case
            when im.expiration_date <= (select max(event_time::date) from {{ ref('stg_inventory_movements') }}) + interval 3 day
            then abs(im.quantity) * 1.5
            else abs(im.quantity) * 0.5
        end) as weighted_stock
    from {{ ref('stg_inventory_movements') }} im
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
    where im.movement_type = 'RECEIPT'
    group by 1, 2
)
select
    dc.cafe_id,
    dc.name as cafe_name,
    di.ingredient_id,
    di.name as ingredient_name,
    di.unit,
    cs.current_balance,
    round(coalesce(ac.avg_7day_usage, 0.001), 4) as avg_daily_consumption,
    round(coalesce(es.weighted_stock, cs.current_balance), 4) as weighted_remaining_stock,
    round(
        coalesce(es.weighted_stock, cs.current_balance)
        / nullif(coalesce(ac.avg_7day_usage, 0.001), 0)
    , 4) as spoilage_risk_index,
    case
        when coalesce(es.weighted_stock, cs.current_balance)
             / nullif(coalesce(ac.avg_7day_usage, 0.001), 0) > 0.8
        then 'RISK: Auto-promo recommended'
        when coalesce(es.weighted_stock, cs.current_balance)
             / nullif(coalesce(ac.avg_7day_usage, 0.001), 0) > 0.5
        then 'WARNING: Monitor stock levels'
        else 'OK: Normal inventory turnover'
    end as prescriptive_action,
    (select string_agg(distinct mi.name, ', ')
     from {{ ref('stg_recipe_ingredients') }} ri
     left join {{ ref('stg_menu_items') }} mi on mi.item_id = ri.item_id
     where ri.ingredient_id = di.ingredient_id
    ) as affected_menu_items
from current_stock cs
left join avg_consumption ac
    on cs.cafe_sk = ac.cafe_sk and cs.ingredient_sk = ac.ingredient_sk
left join expiring_soon es
    on cs.cafe_sk = es.cafe_sk and cs.ingredient_sk = es.ingredient_sk
left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = cs.cafe_sk
left join {{ ref('dim_ingredient') }} di on di.ingredient_sk = cs.ingredient_sk
where cs.current_balance > 0
