-- Test: every stg_order_line must reference existing item_id in stg_menu_items
select ol.line_id, ol.item_id
from {{ ref('stg_order_lines') }} ol
left join {{ ref('stg_menu_items') }} mi on ol.item_id = mi.item_id
where mi.item_id is null
