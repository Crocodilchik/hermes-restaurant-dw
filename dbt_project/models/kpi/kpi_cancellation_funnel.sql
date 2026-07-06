-- KPI 4 (Diagnostic): Order cancellation funnel by stage
with order_statuses as (
    select
        os.order_id,
        coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk, 0::ubigint) as cafe_sk,
        os.status,
        coalesce(os.created_at, os.event_time) as event_ts
    from {{ ref('stg_orders_all_transitions') }} os
    left join {{ ref('dim_cafe') }} dc_pit
        on dc_pit.cafe_id = os.cafe_id
        and dc_pit.valid_from <= coalesce(os.created_at, os.event_time)
        and (dc_pit.valid_to is null or dc_pit.valid_to > coalesce(os.created_at, os.event_time))
    left join {{ ref('dim_cafe') }} dc_cur
        on dc_cur.cafe_id = os.cafe_id
        and dc_cur.is_current
        and dc_pit.cafe_sk is null
),
order_final_status as (
    select order_id, status as final_status
    from order_statuses
    qualify row_number() over (partition by order_id order by event_ts desc) = 1
),
stage_counts as (
    select
        os.cafe_sk,
        count(distinct os.order_id) as total_orders,
        count(distinct case when os.status = 'CREATED' then os.order_id end) as stage_created,
        count(distinct case when os.status = 'PAID' then os.order_id end) as stage_paid,
        count(distinct case when os.status = 'PREPARING' then os.order_id end) as stage_preparing,
        count(distinct case when os.status = 'READY' then os.order_id end) as stage_ready,
        count(distinct case when os.status = 'DISPATCHED' then os.order_id end) as stage_dispatched,
        count(distinct case when os.status = 'COMPLETED' then os.order_id end) as stage_completed,
        count(distinct case when fs.final_status = 'CANCELLED' then os.order_id end) as stage_cancelled
    from order_statuses os
    left join order_final_status fs on os.order_id = fs.order_id
    group by os.cafe_sk
)
select
    dc.cafe_id,
    dc.name as cafe_name,
    total_orders,
    stage_created,
    stage_paid,
    greatest(0.00, least(100.00, round((stage_created - stage_paid) * 100.0 / nullif(stage_created, 0), 2))) as dropoff_created_to_paid_pct,
    stage_preparing,
    greatest(0.00, least(100.00, round((stage_paid - stage_preparing) * 100.0 / nullif(stage_paid, 0), 2))) as dropoff_paid_to_preparing_pct,
    stage_ready,
    greatest(0.00, least(100.00, round((stage_preparing - stage_ready) * 100.0 / nullif(stage_preparing, 0), 2))) as dropoff_preparing_to_ready_pct,
    stage_dispatched,
    stage_completed,
    stage_cancelled,
    round(stage_cancelled * 100.0 / nullif(total_orders, 0), 2) as cancellation_rate_pct,
    case greatest(
        coalesce(stage_created - stage_paid, 0),
        coalesce(stage_paid - stage_preparing, 0),
        coalesce(stage_preparing - stage_ready, 0)
    )
        when coalesce(stage_created - stage_paid, 0)
            then 'CREATED->PAID: payment confirmation bottleneck'
        when coalesce(stage_paid - stage_preparing, 0)
            then 'PAID->PREPARING: order acceptance bottleneck'
        when coalesce(stage_preparing - stage_ready, 0)
            then 'PREPARING->READY: kitchen bottleneck'
        else 'No clear bottleneck'
    end as bottleneck_stage
from stage_counts sc
left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = sc.cafe_sk
where sc.cafe_sk > 0
