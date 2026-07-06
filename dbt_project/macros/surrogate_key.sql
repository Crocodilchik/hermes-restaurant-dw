{% macro surrogate_key(nk, valid_from) %}
    cast('0x' || substr(md5(concat(
        cast({{ nk }} as varchar),
        '_',
        cast({{ valid_from }} as varchar)
    )), 1, 15) as ubigint)
{% endmacro %}
