-- dim_menu_item: SCD Type 2 — valid_to/is_current from Silver SCD2 (no redundant LEAD)
-- cost_price: pre-calculated recipe explosion (PIT ingredient costs at valid_from)
with mi_base as (
    select
        mi.item_id,
        mi.name,
        mi.selling_price,
        mi.is_active,
        mi.valid_from,
        mi.valid_to,
        mi.is_current,
        coalesce(cat.name, 'Unknown') as category_name
    from {{ ref('stg_menu_items') }} mi
    left join {{ ref('stg_categories') }} cat
        on mi.category_id = cat.category_id
),
ingredient_cost_pit as (
    -- SCD2 ingredient cost timeline for PIT joins
    -- Uses LEAD to construct ingredient cost validity intervals for recipe explosion
    select
        ingredient_id,
        valid_from as ing_valid_from,
        default_cost_per_unit,
        lead(valid_from) over (
            partition by ingredient_id
            order by valid_from
        ) as ing_valid_to
    from {{ ref('stg_ingredients') }}
),
recipe_cogs as (
    select
        mi.item_id,
        mi.valid_from,
        sum(ri.qty_per_unit * coalesce(ing.default_cost_per_unit, 0)) as cost_price
    from {{ ref('stg_menu_items') }} mi
    inner join {{ ref('stg_recipe_ingredients') }} ri
        on ri.item_id = mi.item_id
    left join ingredient_cost_pit ing
        on ing.ingredient_id = ri.ingredient_id
        and ing.ing_valid_from <= mi.valid_from
        and (ing.ing_valid_to is null or ing.ing_valid_to > mi.valid_from)
    group by mi.item_id, mi.valid_from
)
select
    {{ surrogate_key('mi.item_id', 'mi.valid_from') }} as item_sk,
    mi.item_id,
    mi.name,
    mi.category_name as category,
    mi.selling_price,
    coalesce(rc.cost_price, 0) as cost_price,
    mi.valid_from,
    mi.valid_to,
    mi.is_current
from mi_base mi
left join recipe_cogs rc
    on rc.item_id = mi.item_id
    and rc.valid_from = mi.valid_from
