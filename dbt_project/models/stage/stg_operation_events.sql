-- Staging: operation_events from Silver Iceberg
select
    event_id::varchar as event_id,
    entity_type::varchar as entity_type,
    event_type::varchar as event_type,
    entity_id::varchar as entity_id,
    try_cast(employee_id as bigint) as employee_id,
    details::varchar as details,
    is_manual_override::varchar as is_manual_override,
    try_cast(occurred_at as timestamp) as occurred_at,
    try_cast(occurred_at as timestamp) as event_time
from {{ silver_source('operation_events') }}
qualify row_number() over (partition by event_id order by event_time desc nulls last) = 1
