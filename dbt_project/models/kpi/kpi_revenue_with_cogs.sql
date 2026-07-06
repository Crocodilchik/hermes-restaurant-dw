-- KPI 2 (Operational): Revenue with dynamic COGS margin
select
    dd.formal_date as report_date,
    dc.cafe_id,
    dc.name as cafe_name,
    count(distinct fs.order_id) as total_orders,
    sum(fs.quantity) as total_items_sold,
    round(sum(fs.base_amount), 2) as gross_revenue,
    round(sum(fs.discount_amount), 2) as total_discounts,
    round(sum(fs.final_amount), 2) as net_revenue,
    round(sum(fs.cost_amount), 2) as total_cogs,
    round(sum(fs.margin_amount), 2) as gross_margin,
    round(sum(fs.margin_amount) / nullif(sum(fs.final_amount), 0) * 100, 2) as margin_pct
from {{ ref('fact_sales') }} fs
left join {{ ref('dim_date') }} dd on dd.date_sk = fs.date_sk
left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = fs.cafe_sk
group by 1, 2, 3
