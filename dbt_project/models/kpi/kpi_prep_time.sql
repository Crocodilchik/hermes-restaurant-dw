-- KPI 1 (Operational): Average PREPARING → READY time per cafe/day
with prep_metrics as (
    select
        dd.formal_date,
        dc.name as cafe_name,
        dc.cafe_id,
        fol.prep_started_at,
        fol.prep_finished_at,
        extract(epoch from (fol.prep_finished_at - fol.prep_started_at)) / 60.0 as prep_minutes
    from {{ ref('fact_order_lifecycle') }} fol
    left join {{ ref('dim_date') }} dd on dd.date_sk = fol.date_sk
    left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = fol.cafe_sk
    where (   fol.prep_started_at is not null
           or fol.prep_finished_at is not null)
      and not fol.is_cancelled
)
select
    formal_date as report_date,
    cafe_id,
    cafe_name,
    count(*) as orders_count,
    round(avg(prep_minutes), 2) as avg_prep_time_min,
    round(min(prep_minutes), 2) as min_prep_time_min,
    round(max(prep_minutes), 2) as max_prep_time_min,
    round(percentile_cont(0.5) within group (order by prep_minutes), 2) as p50_prep_time_min,
    round(percentile_cont(0.95) within group (order by prep_minutes), 2) as p95_prep_time_min
from prep_metrics
group by 1, 2, 3
