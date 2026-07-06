-- dim_ingredient: SCD Type 2 — valid_to/is_current from Silver SCD2 (no redundant LEAD)
select
    {{ surrogate_key('ingredient_id', 'valid_from') }} as ingredient_sk,
    ingredient_id,
    name,
    unit,
    default_cost_per_unit,
    default_shelf_life_days,
    valid_from,
    valid_to,
    is_current
from {{ ref('stg_ingredients') }}
