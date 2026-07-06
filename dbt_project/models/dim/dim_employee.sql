-- dim_employee: SCD Type 2 — valid_to/is_current from Silver SCD2 (no redundant LEAD)
-- Resolves cafe_sk via Point-in-Time join
with emp_base as (
    select
        s.employee_id,
        s.full_name,
        s.role,
        s.cafe_id,
        s.hire_date,
        s.valid_from,
        s.valid_to,
        s.is_current,
        dc.cafe_sk
    from {{ ref('stg_employees') }} s
    left join {{ ref('dim_cafe') }} dc
        on s.cafe_id = dc.cafe_id
        and dc.valid_from <= s.valid_from
        and (dc.valid_to is null or dc.valid_to > s.valid_from)
)
select
    {{ surrogate_key('employee_id', 'valid_from') }} as emp_sk,
    employee_id,
    full_name,
    role,
    cafe_sk,
    hire_date,
    valid_from,
    valid_to,
    is_current
from emp_base
