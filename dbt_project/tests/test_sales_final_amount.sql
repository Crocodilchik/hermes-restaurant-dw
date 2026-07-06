-- Test: fact_sales final_amount equals base_price * quantity * (1 - discount_pct/100)
select sale_sk, final_amount, base_amount, discount_pct
from (
    select
        fs.sale_sk,
        fs.final_amount,
        fs.base_amount,
        (fs.discount_amount / nullif(fs.base_amount, 0)) * 100 as discount_pct
    from {{ ref('fact_sales') }} fs
    where fs.base_amount > 0
) sub
where abs(final_amount - (base_amount * (1 - discount_pct / 100.0))) > 0.02
