{% test unique_current_per_nk(model, natural_key) %}
    with current_dupes as (
        select
            {{ natural_key }},
            count(*) as current_count
        from {{ model }}
        where is_current = true
        group by {{ natural_key }}
        having count(*) > 1
    )
    select * from current_dupes
{% endtest %}
