{% macro silver_source(table_name) %}
    read_parquet('s3://silver/iceberg-warehouse/{{ table_name }}/**/*.parquet',
        HIVE_PARTITIONING=true)
{% endmacro %}
