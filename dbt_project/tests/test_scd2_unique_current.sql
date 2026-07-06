-- Test: SCD2 is_current flag correctness — only one current row per NK
select nk, count
from (
    select cafe_id as nk, count(*) as count
    from {{ ref('dim_cafe') }}
    where is_current = true
    group by cafe_id
    having count(*) > 1
    union all
    select employee_id as nk, count(*) as count
    from {{ ref('dim_employee') }}
    where is_current = true
    group by employee_id
    having count(*) > 1
    union all
    select item_id as nk, count(*) as count
    from {{ ref('dim_menu_item') }}
    where is_current = true
    group by item_id
    having count(*) > 1
    union all
    select ingredient_id as nk, count(*) as count
    from {{ ref('dim_ingredient') }}
    where is_current = true
    group by ingredient_id
    having count(*) > 1
    union all
    select customer_id as nk, count(*) as count
    from {{ ref('dim_customer') }}
    where is_current = true
    group by customer_id
    having count(*) > 1
    union all
    select address_id as nk, count(*) as count
    from {{ ref('dim_address') }}
    where is_current = true
    group by address_id
    having count(*) > 1
) sub
