-- Staging: orders from Silver Iceberg (latest per order_id)
select
    order_id::varchar as order_id,
    cafe_id::bigint as cafe_id,
    customer_id::varchar as customer_id,
    address_id::varchar as address_id,
    order_type::varchar as order_type,
    status::varchar as status,
    try_strptime(created_at, '%Y-%m-%dT%H:%M:%S.%fZ') as created_at,
    try_strptime(updated_at, '%Y-%m-%dT%H:%M:%S.%fZ') as updated_at,
    waiter_id::bigint as waiter_id,
    driver_id::bigint as driver_id,
    try_strptime(estimated_delivery_time, '%Y-%m-%dT%H:%M:%S.%fZ') as estimated_delivery_time,
    try_strptime(actual_delivery_time, '%Y-%m-%dT%H:%M:%S.%fZ') as actual_delivery_time,
    coalesce(try_strptime(created_at, '%Y-%m-%dT%H:%M:%S.%fZ'), current_timestamp) as event_time
from {{ silver_source('orders') }}
where order_id is not null
  and cafe_id is not null
qualify row_number() over (partition by order_id order by event_time desc) = 1
