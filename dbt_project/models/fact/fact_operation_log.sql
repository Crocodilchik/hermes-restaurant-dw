{{ config(
    materialized='incremental',
    unique_key='event_sk'
) }}

-- fact_operation_log: Event log from Redpanda operation_events topic
select
    cast('0x' || substr(md5(
        coalesce(se.event_id, 'NULL') || '_' ||
        coalesce(cast(se.occurred_at as varchar), 'NULL')
    ), 1, 15) as ubigint) as event_sk,
    coalesce(dd.date_sk, 0::ubigint) as date_sk,
    se.entity_type,
    se.event_type,
    se.entity_id,
    coalesce(de_pit.emp_sk, de_cur.emp_sk) as emp_sk,
    se.occurred_at,
    try_cast(se.is_manual_override as boolean) as is_manual_override
from {{ ref('stg_operation_events') }} se
left join {{ ref('dim_date') }} dd on dd.formal_date = se.occurred_at::date
left join {{ ref('dim_employee') }} de_pit
    on de_pit.employee_id = se.employee_id
    and de_pit.valid_from <= se.occurred_at and (de_pit.valid_to is null or de_pit.valid_to > se.occurred_at)
left join {{ ref('dim_employee') }} de_cur
    on de_cur.employee_id = se.employee_id
    and de_cur.is_current
    and de_pit.emp_sk is null
{% if is_incremental() %}
where se.occurred_at > (select max(occurred_at) from {{ this }} where occurred_at is not null)
{% endif %}
