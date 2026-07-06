#!/bin/sh
# =============================================================================
# Register Debezium Postgres source connectors for all 12 OLTP tables
# 4 additional topics (operation_events, price_overrides, kitchen_events,
# delivery_events) are created in redpanda-init — generator sends there directly.
# Total = 16 CDC/realtime topics.
# =============================================================================

set -e

BEZ_URL="${DEBEZIUM_URL:-http://debezium:8083}"
PG_HOST="${PG_HOST:-postgres}"
PG_USER="${PG_USER:-oltp_user}"
PG_PASS="${PG_PASSWORD:-oltp_pass}"
PG_DB="${PG_DB:-oltp}"

echo "=== Waiting for Debezium Connect REST API ==="
for i in $(seq 1 30); do
    if curl -sf "${BEZ_URL}/connectors" > /dev/null 2>&1; then
        echo "  Debezium Connect ready."
        break
    fi
    echo "  Attempt $i/30 — retrying in 3s..."
    sleep 3
done

register_connector() {
    local tbl="$1"
    local connector_name="pg-${tbl}"

    echo "=== Registering connector: ${connector_name} ==="

    curl -s -X PUT "${BEZ_URL}/connectors/${connector_name}/config" \
        -H "Content-Type: application/json" \
        -d "{
          \"connector.class\": \"io.debezium.connector.postgresql.PostgresConnector\",
          \"database.hostname\": \"${PG_HOST}\",
          \"database.port\": \"5432\",
          \"database.user\": \"${PG_USER}\",
          \"database.password\": \"${PG_PASS}\",
          \"database.dbname\": \"${PG_DB}\",
          \"topic.prefix\": \"oltp\",
          \"table.include.list\": \"public.${tbl}\",
          \"plugin.name\": \"pgoutput\",
          \"publication.name\": \"debezium_pub\",
          \"publication.autocreate.mode\": \"all_tables\",
          \"slot.name\": \"debezium_${tbl}\",
          \"key.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
          \"value.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
          \"key.converter.schemas.enable\": \"false\",
          \"value.converter.schemas.enable\": \"false\",
          \"transforms\": \"unwrap\",
          \"transforms.unwrap.type\": \"io.debezium.transforms.ExtractNewRecordState\",
          \"transforms.unwrap.drop.tombstones\": \"false\",
          \"snapshot.mode\": \"initial\",
          \"heartbeat.interval.ms\": \"10000\",
          \"max.batch.size\": \"2048\",
          \"max.queue.size\": \"8192\",
          \"decimal.handling.mode\": \"double\"
        }" 2>/dev/null

    echo ""
}

# 12 OLTP tables → 12 CDC topics
register_connector cafes
register_connector employees
register_connector customers
register_connector customer_addresses
register_connector categories
register_connector ingredients
register_connector menu_items
register_connector recipe_ingredients
register_connector orders
register_connector order_lines
register_connector order_reviews
register_connector inventory_movements

echo "=== All connectors registered ==="
echo ""
echo "=== Connector status ==="
curl -sf "${BEZ_URL}/connectors"
