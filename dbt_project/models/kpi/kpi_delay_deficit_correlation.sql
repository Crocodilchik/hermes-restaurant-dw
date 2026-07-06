-- KPI 3 (Diagnostic): Correlation between order delays and ingredient waste/deficit
with daily_waste as (
    select
        im.event_time::date as snapshot_date,
        dc.cafe_sk,
        sum(case when im.movement_type = 'WASTE' then abs(im.quantity) else 0 end) as total_waste_qty
    from {{ ref('stg_inventory_movements') }} im
    left join {{ ref('dim_cafe') }} dc
        on dc.cafe_id = im.cafe_id
        and dc.valid_from <= im.event_time
        and (dc.valid_to is null or dc.valid_to > im.event_time)
    group by 1, 2
),
daily_prep as (
    select
        dd.formal_date,
        fol.cafe_sk,
        avg(extract(epoch from (fol.prep_finished_at - fol.prep_started_at)) / 60.0) as avg_prep_min
    from {{ ref('fact_order_lifecycle') }} fol
    left join {{ ref('dim_date') }} dd on dd.date_sk = fol.date_sk
    where (   fol.prep_started_at is not null
           or fol.prep_finished_at is not null)
      and not fol.is_cancelled
    group by 1, 2
),
paired as (
    select
        p.cafe_sk,
        p.avg_prep_min,
        coalesce(w.total_waste_qty, 0) as total_waste_qty
    from daily_prep p
    left join daily_waste w
        on w.snapshot_date = p.formal_date
        and w.cafe_sk = p.cafe_sk
),
means as (
    select
        cafe_sk,
        avg(avg_prep_min) as mean_prep,
        avg(total_waste_qty) as mean_waste,
        stddev_pop(avg_prep_min) as std_prep,
        stddev_pop(total_waste_qty) as std_waste,
        count(*) as n
    from paired
    group by cafe_sk
),
covars as (
    select
        p.cafe_sk,
        avg((p.avg_prep_min - m.mean_prep) * (p.total_waste_qty - m.mean_waste)) as covar
    from paired p
    join means m on p.cafe_sk = m.cafe_sk
    group by p.cafe_sk
)
select
    dc.cafe_id,
    dc.name as cafe_name,
    m.n as days_with_data,
    round(m.mean_prep, 2) as avg_prep_time_min,
    round(m.mean_waste, 2) as avg_daily_waste_qty,
    round(c.covar / nullif(m.std_prep * m.std_waste, 0), 4) as correlation_coefficient,
    case
        when c.covar / nullif(m.std_prep * m.std_waste, 0) > 0.5 then 'Strong positive: waste spikes correlate with delays'
        when c.covar / nullif(m.std_prep * m.std_waste, 0) > 0.3 then 'Moderate positive correlation'
        when c.covar / nullif(m.std_prep * m.std_waste, 0) < -0.3 then 'Negative correlation (unexpected)'
        else 'Weak or no correlation'
    end as diagnosis
from covars c
join means m on c.cafe_sk = m.cafe_sk
left join {{ ref('dim_cafe') }} dc on dc.cafe_sk = c.cafe_sk
where m.n >= 2
