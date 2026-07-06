{{ config(
    materialized='incremental',
    unique_key='order_lifecycle_sk'
) }}

-- fact_order_lifecycle: Accumulating snapshot — one row per order
-- Aggregates all CDC status transitions into lifecycle timestamps
with transitions as (
    select
        order_id,
        cafe_id,
        customer_id,
        address_id,
        waiter_id,
        driver_id,
        order_type,
        status,
        coalesce(event_time, created_at) as event_ts,
        max(coalesce(event_time, created_at)) over (partition by order_id) as max_event_time
    from {{ ref('stg_orders_all_transitions') }}
    {% if is_incremental() %}
    where coalesce(event_time, created_at) > (
        select coalesce(max(watermark_at), timestamp '1900-01-01') from {{ this }}
    )
    {% endif %}
),
lifecycle as (
    select
        order_id,
        max(cafe_id) as cafe_id,
        max(customer_id) as customer_id,
        max(address_id) as address_id,
        max(waiter_id) as waiter_id,
        max(driver_id) as driver_id,
        max(order_type) as order_type,
        min(event_ts) as created_at,
        max(max_event_time) as watermark_at,
        max(case when status = 'PAID' then event_ts end) as paid_at,
        max(case when status = 'PREPARING' then event_ts end) as prep_started_at,
        max(case when status = 'READY' then event_ts end) as prep_finished_at,
        max(case when status = 'DISPATCHED' then event_ts end) as dispatched_at,
        max(case when status = 'COMPLETED' then event_ts end) as completed_at,
        max(case when status = 'CANCELLED' then true else false end) as is_cancelled,
        max(case when event_ts = max_event_time then status end) as final_status,
        min(event_ts)::date as order_date
    from transitions
    group by order_id
)
select
    {{ surrogate_key('order_id', 'lc.created_at') }} as order_lifecycle_sk,
    lc.order_id,
    cast(coalesce(dd.date_sk, '0x000000000000000'::ubigint) as ubigint) as date_sk,
    coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk, 0::ubigint) as cafe_sk,
    coalesce(dcust_pit.cust_sk, dcust_cur.cust_sk, 0::ubigint) as cust_sk,
    coalesce(dw_pit.emp_sk, dw_cur.emp_sk, 0::ubigint) as waiter_sk,
    coalesce(ddr_pit.emp_sk, ddr_cur.emp_sk, 0::ubigint) as driver_sk,
    lc.created_at,
    lc.paid_at,
    lc.prep_started_at,
    lc.prep_finished_at,
    lc.dispatched_at,
    lc.completed_at,
    round(extract(epoch from (lc.prep_finished_at - lc.prep_started_at)) / 60.0, 2) as prep_duration_min,
    round(extract(epoch from (lc.completed_at - lc.dispatched_at)) / 60.0, 2) as delivery_duration_min,
    lc.final_status,
    lc.is_cancelled,
    lc.watermark_at
from lifecycle lc
left join {{ ref('dim_date') }} dd on dd.formal_date = lc.order_date
left join {{ ref('dim_cafe') }} dc_pit on dc_pit.cafe_id = lc.cafe_id and dc_pit.valid_from <= lc.created_at and (dc_pit.valid_to is null or dc_pit.valid_to > lc.created_at)
left join {{ ref('dim_cafe') }} dc_cur on dc_cur.cafe_id = lc.cafe_id and dc_cur.is_current and dc_pit.cafe_sk is null
left join {{ ref('dim_customer') }} dcust_pit on dcust_pit.customer_id = lc.customer_id and dcust_pit.valid_from <= lc.created_at and (dcust_pit.valid_to is null or dcust_pit.valid_to > lc.created_at)
left join {{ ref('dim_customer') }} dcust_cur on dcust_cur.customer_id = lc.customer_id and dcust_cur.is_current and dcust_pit.cust_sk is null
left join {{ ref('dim_employee') }} dw_pit on dw_pit.employee_id = lc.waiter_id and dw_pit.valid_from <= lc.created_at and (dw_pit.valid_to is null or dw_pit.valid_to > lc.created_at)
left join {{ ref('dim_employee') }} dw_cur on dw_cur.employee_id = lc.waiter_id and dw_cur.is_current and dw_pit.emp_sk is null
left join {{ ref('dim_employee') }} ddr_pit on ddr_pit.employee_id = lc.driver_id and ddr_pit.valid_from <= lc.created_at and (ddr_pit.valid_to is null or ddr_pit.valid_to > lc.created_at)
left join {{ ref('dim_employee') }} ddr_cur on ddr_cur.employee_id = lc.driver_id and ddr_cur.is_current and ddr_pit.emp_sk is null
