-- dim_date: Calendar dimension
with date_range as (
    select unnest(generate_series(
        date '2020-01-01',
        date '2035-12-31',
        interval '1 day'
    )) as d
)
select
    d as formal_date,
    cast('0x' || substr(md5(d::varchar || '_' || d::varchar), 1, 15) as ubigint) as date_sk,
    extract(year from d) as year,
    extract(month from d) as month,
    extract(day from d) as day,
    extract(quarter from d) as quarter,
    case when extract(dow from d) in (0, 6) then true else false end as is_weekend,
    case when
        (extract(month from d) = 1 and extract(day from d) <= 7)
        or (extract(month from d) = 2 and extract(day from d) = 23)
        or (extract(month from d) = 3 and extract(day from d) = 8)
        or (extract(month from d) = 5 and extract(day from d) in (1, 9))
        or (extract(month from d) = 6 and extract(day from d) = 12)
        or (extract(month from d) = 11 and extract(day from d) = 4)
    then true else false end as is_holiday
from date_range
