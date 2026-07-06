-- Staging: order_reviews from Silver Iceberg
select
    review_id::varchar as review_id,
    order_id::varchar as order_id,
    employee_id::bigint as employee_id,
    rating::bigint as rating,
    comment::varchar as comment,
    try_cast(created_at as timestamp) as event_time
from {{ silver_source('order_reviews') }}
where review_id is not null
qualify row_number() over (partition by review_id order by event_time desc) = 1
