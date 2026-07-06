{% macro scd2_lead(nk_col, valid_from_col) %}
    lead({{ valid_from_col }}) over (
        partition by {{ nk_col }}
        order by {{ valid_from_col }}
    ) as valid_to,
    (lead({{ valid_from_col }}) over (
        partition by {{ nk_col }}
        order by {{ valid_from_col }}
    ) is null) as is_current
{% endmacro %}
