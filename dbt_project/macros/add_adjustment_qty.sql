{% macro add_adjustment_qty_column() %}
    {% do adapter.execute("ALTER TABLE analytics.main.fact_inventory_balance ADD COLUMN IF NOT EXISTS adjustment_qty DECIMAL(18,4) DEFAULT 0") %}
    {% do print('Column adjustment_qty added (or already exists)') %}
{% endmacro %}
