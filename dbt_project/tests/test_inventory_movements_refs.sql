-- Test: every inventory movement should have valid cafe_id and ingredient_id
select im.movement_id, im.cafe_id, im.ingredient_id
from {{ ref('fact_inventory_movements') }} im
left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = im.cafe_sk
left join {{ ref('dim_ingredient') }} di on di.ingredient_sk = im.ingredient_sk
where dc.cafe_sk is null or di.ingredient_sk is null
