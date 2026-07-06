{{ config(
    materialized='incremental',
    unique_key='review_sk'
) }}

-- fact_reviews: Transactional — one row per review
select
    {{ surrogate_key('r.review_id', 'r.event_time') }} as review_sk,
    r.order_id,
    coalesce(dd.date_sk, 0::ubigint) as date_sk,
    coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk, 0::ubigint) as cafe_sk,
    coalesce(dcust_pit.cust_sk, dcust_cur.cust_sk, 0::ubigint) as cust_sk,
    coalesce(de_pit.emp_sk, de_cur.emp_sk, 0::ubigint) as employee_sk,
    r.rating,
    r.comment,
    r.event_time as created_at
from {{ ref('stg_order_reviews') }} r
inner join {{ ref('stg_orders') }} o on r.order_id = o.order_id
left join {{ ref('dim_date') }} dd on dd.formal_date = r.event_time::date
left join {{ ref('dim_cafe') }} dc_pit on dc_pit.cafe_id = o.cafe_id and dc_pit.valid_from <= r.event_time and (dc_pit.valid_to is null or dc_pit.valid_to > r.event_time)
left join {{ ref('dim_cafe') }} dc_cur on dc_cur.cafe_id = o.cafe_id and dc_cur.is_current and dc_pit.cafe_sk is null
left join {{ ref('dim_customer') }} dcust_pit on dcust_pit.customer_id = o.customer_id and dcust_pit.valid_from <= r.event_time and (dcust_pit.valid_to is null or dcust_pit.valid_to > r.event_time)
left join {{ ref('dim_customer') }} dcust_cur on dcust_cur.customer_id = o.customer_id and dcust_cur.is_current and dcust_pit.cust_sk is null
left join {{ ref('dim_employee') }} de_pit on de_pit.employee_id = r.employee_id and de_pit.valid_from <= r.event_time and (de_pit.valid_to is null or de_pit.valid_to > r.event_time)
left join {{ ref('dim_employee') }} de_cur on de_cur.employee_id = r.employee_id and de_cur.is_current and de_pit.emp_sk is null
{% if is_incremental() %}
where r.event_time > (select max(created_at) from {{ this }})
{% endif %}
