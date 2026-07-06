{{ config(
    materialized='incremental',
    unique_key='sale_sk'
) }}

-- fact_sales: Transactional — one row per order line
-- COGS sourced from dim_menu_item.cost_price (pre-calculated recipe explosion)
with order_enriched as (
    select
        ol.line_id,
        ol.order_id,
        ol.item_id,
        ol.base_price,
        ol.discount_pct,
        ol.final_price,
        ol.quantity,
        ol.event_time,
        o.order_date::date as order_date,
        o.cafe_id,
        o.customer_id,
        o.address_id,
        o.waiter_id,
        o.driver_id,
        o.order_type,
        o.status as order_status
    from {{ ref('stg_order_lines') }} ol
    inner join (
        select
            order_id, cafe_id, customer_id, address_id, waiter_id, driver_id,
            order_type, status,
            coalesce(created_at, event_time)::date as order_date,
            coalesce(created_at, event_time) as order_created_at
        from {{ ref('stg_orders') }}
    ) o on ol.order_id = o.order_id
)
select
    {{ surrogate_key('ol.line_id', 'ol.event_time') }} as sale_sk,
    ol.line_id as order_line_id,
    ol.order_id,
    cast(dd.date_sk as ubigint) as date_sk,
    coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk,
    coalesce(di_pit.item_sk, di_cur.item_sk) as item_sk,
    coalesce(dcust_pit.cust_sk, dcust_cur.cust_sk) as cust_sk,
    coalesce(da_pit.address_sk, da_cur.address_sk) as address_sk,
    coalesce(dw_pit.emp_sk, dw_cur.emp_sk) as server_sk,
    coalesce(ddr_pit.emp_sk, ddr_cur.emp_sk) as driver_sk,
    ol.quantity,
    (ol.base_price * ol.quantity) as base_amount,
    round(ol.base_price * (ol.discount_pct / 100.0) * ol.quantity, 2) as discount_amount,
    round(ol.final_price * ol.quantity, 2) as final_amount,
    round(coalesce(coalesce(di_pit.cost_price, di_cur.cost_price), ol.base_price * 0.3) * ol.quantity, 2) as cost_amount,
    round(ol.final_price * ol.quantity - coalesce(coalesce(di_pit.cost_price, di_cur.cost_price), ol.base_price * 0.3) * ol.quantity, 2) as margin_amount,
    ol.order_type,
    ol.event_time as created_at
from order_enriched ol
left join {{ ref('dim_date') }} dd on dd.formal_date = ol.order_date
left join {{ ref('dim_cafe') }} dc_pit on dc_pit.cafe_id = ol.cafe_id and dc_pit.valid_from <= ol.event_time and (dc_pit.valid_to is null or dc_pit.valid_to > ol.event_time)
left join {{ ref('dim_cafe') }} dc_cur on dc_cur.cafe_id = ol.cafe_id and dc_cur.is_current and dc_pit.cafe_sk is null
left join {{ ref('dim_menu_item') }} di_pit on di_pit.item_id = ol.item_id and di_pit.valid_from <= ol.event_time and (di_pit.valid_to is null or di_pit.valid_to > ol.event_time)
left join {{ ref('dim_menu_item') }} di_cur on di_cur.item_id = ol.item_id and di_cur.is_current and di_pit.item_sk is null
left join {{ ref('dim_customer') }} dcust_pit on dcust_pit.customer_id = ol.customer_id and dcust_pit.valid_from <= ol.event_time and (dcust_pit.valid_to is null or dcust_pit.valid_to > ol.event_time)
left join {{ ref('dim_customer') }} dcust_cur on dcust_cur.customer_id = ol.customer_id and dcust_cur.is_current and dcust_pit.cust_sk is null
left join {{ ref('dim_address') }} da_pit on da_pit.address_id = ol.address_id and da_pit.valid_from <= ol.event_time and (da_pit.valid_to is null or da_pit.valid_to > ol.event_time)
left join {{ ref('dim_address') }} da_cur on da_cur.address_id = ol.address_id and da_cur.is_current and da_pit.address_sk is null
left join {{ ref('dim_employee') }} dw_pit on dw_pit.employee_id = ol.waiter_id and dw_pit.valid_from <= ol.event_time and (dw_pit.valid_to is null or dw_pit.valid_to > ol.event_time)
left join {{ ref('dim_employee') }} dw_cur on dw_cur.employee_id = ol.waiter_id and dw_cur.is_current and dw_pit.emp_sk is null
left join {{ ref('dim_employee') }} ddr_pit on ddr_pit.employee_id = ol.driver_id and ddr_pit.valid_from <= ol.event_time and (ddr_pit.valid_to is null or ddr_pit.valid_to > ol.event_time)
left join {{ ref('dim_employee') }} ddr_cur on ddr_cur.employee_id = ol.driver_id and ddr_cur.is_current and ddr_pit.emp_sk is null
where coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) is not null
  and coalesce(di_pit.item_sk, di_cur.item_sk) is not null
  and coalesce(dcust_pit.cust_sk, dcust_cur.cust_sk) is not null
  and coalesce(da_pit.address_sk, da_cur.address_sk) is not null
  and (coalesce(dw_pit.emp_sk, dw_cur.emp_sk) is not null
       or coalesce(ddr_pit.emp_sk, ddr_cur.emp_sk) is not null)
  and dd.date_sk is not null
  and ol.final_price is not null
{% if is_incremental() %}
  and ol.event_time > (select max(created_at) from {{ this }})
{% endif %}
