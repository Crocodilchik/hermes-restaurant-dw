-- Get row counts via macro
{% macro get_counts() %}
    {% set models = ['stg_orders_all_transitions', 'fact_order_lifecycle', 'kpi_cancellation_funnel'] %}
    {% for m in models %}
        {% set rows = run_query('select count(*) from {{ ref("' ~ m ~ '") }}') %}
        {% do print(m ~ ': ' ~ rows) %}
    {% endfor %}
{% endmacro %}
