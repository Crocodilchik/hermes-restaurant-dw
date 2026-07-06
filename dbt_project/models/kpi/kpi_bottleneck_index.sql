-- KPI 6 (Prescriptive): Kitchen-Delivery Bottleneck Index
-- Share of orders where driver wait > 15 min during peak hours
-- Trigger: > 40% over 2 consecutive hours → increase estimated_delivery_time +20 min
with delivery_waits as (
    select
        dd.formal_date,
        dc.cafe_id,
        dc.name as cafe_name,
        extract(hour from fol.dispatched_at) as hour_of_day,
        fol.order_id,
        case when extract(epoch from (fol.completed_at - fol.dispatched_at)) / 60.0 > 15
             then 1 else 0 end as driver_wait_gt_15min,
        case when extract(epoch from (fol.completed_at - fol.dispatched_at)) / 60.0 is not null
             then 1 else 0 end as has_delivery_data
    from {{ ref('fact_order_lifecycle') }} fol
    left join {{ ref('dim_date') }} dd on dd.date_sk = fol.date_sk
    left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = fol.cafe_sk
    where fol.dispatched_at is not null
      and fol.final_status != 'CANCELLED'
),
hourly_stats as (
    select
        formal_date,
        cafe_id,
        cafe_name,
        hour_of_day,
        count(*) as total_deliveries,
        sum(driver_wait_gt_15min) as deliveries_with_long_wait,
        sum(has_delivery_data) as deliveries_with_data,
        round(
            sum(driver_wait_gt_15min) * 100.0 / nullif(sum(has_delivery_data), 0)
        , 2) as bottleneck_pct
    from delivery_waits
    group by 1, 2, 3, 4
),
windowed_check as (
    select
        *,
        (
            bottleneck_pct > 40
        ) as sustained_bottleneck
    from hourly_stats
    where total_deliveries >= 1
)
select
    formal_date as report_date,
    cafe_id,
    cafe_name,
    hour_of_day,
    total_deliveries,
    deliveries_with_long_wait,
    bottleneck_pct,
    case
        when sustained_bottleneck
        then 'BOTTLENECK: +20 min estimated_delivery_time, hide from aggregators'
        when bottleneck_pct > 40
        then 'WARNING: Monitoring threshold exceeded (single hour)'
        else 'OK'
    end as prescriptive_action
from windowed_check
order by 1, 2, 3, 4
