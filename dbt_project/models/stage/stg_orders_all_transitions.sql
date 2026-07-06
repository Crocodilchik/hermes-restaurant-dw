-- Staging: all order status transitions from Silver Iceberg (order_status_transitions)
-- APPEND-only table — stores ALL CDC events, not just latest per order_id
-- Source: 06_spark_silver.py → handle_order_transitions()
with raw_transitions as (
    select
        order_id::varchar as order_id,
        cafe_id::bigint as cafe_id,
        customer_id::varchar as customer_id,
        address_id::varchar as address_id,
        waiter_id::bigint as waiter_id,
        driver_id::bigint as driver_id,
        order_type::varchar as order_type,
        upper(status) as status,
        try_strptime(created_at, '%Y-%m-%dT%H:%M:%S.%fZ') as created_at,
        event_time::timestamp as event_time
    from {{ silver_source('order_status_transitions') }}
    where order_id is not null
      and cafe_id is not null
),
deduped as (
    select *
    from raw_transitions
    where status in (
        'CREATED', 'PAID', 'PREPARING', 'READY',
        'DISPATCHED', 'COMPLETED', 'CANCELLED'
    )
    -- Dedup exact-duplicate CDC events: same order_id + status + event_time
    qualify row_number() over (
        partition by order_id, status, event_time
        order by event_time
    ) = 1
)
select
    order_id,
    cafe_id,
    customer_id,
    address_id,
    waiter_id,
    driver_id,
    order_type,
    status,
    created_at,
    event_time
from deduped
