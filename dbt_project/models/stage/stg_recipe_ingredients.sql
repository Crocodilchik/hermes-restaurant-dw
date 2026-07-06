-- Staging: recipe_ingredients from Silver Iceberg
select
    item_id::bigint as item_id,
    ingredient_id::bigint as ingredient_id,
    try_cast(qty_per_unit as decimal(10,4)) as qty_per_unit
from {{ silver_source('recipe_ingredients') }}
where item_id is not null
  and ingredient_id is not null
  and try_cast(qty_per_unit as decimal(10,4)) is not null
