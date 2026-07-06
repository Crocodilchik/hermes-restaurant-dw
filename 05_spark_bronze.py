#!/usr/bin/env python3
"""
=============================================================================
05_spark_bronze.py — Bronze Layer: CDC ingestion from Redpanda → MinIO
=============================================================================

Reads 16 Redpanda topics (12 CDC + 4 direct-event), validates records
against business rules, and writes:
  - Valid data  → s3a://bronze/cdc/{table}/   as Parquet
  - Invalid data → s3a://bronze/dlq/{table}/  as Parquet (dead-letter queue)

Watermark: 4 hours on event time (Kafka timestamp).
Checkpoint: s3a://spark-checkpoints/bronze/

Usage:
  spark-submit 05_spark_bronze.py            # streaming mode (continuous)
  spark-submit 05_spark_bronze.py --batch    # batch mode (process available, stop)
"""

import sys
import signal
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct, lit, when, expr,
    regexp_extract, current_timestamp, year, month, dayofmonth,
    from_unixtime, cast, map_from_entries, transform,
    coalesce, element_at, row_number, to_date
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StringType, LongType, TimestampType, StructType, StructField,
    MapType, ArrayType, BinaryType
)

# =============================================================================
# CONFIGURATION
# =============================================================================
KAFKA_BOOTSTRAP = "redpanda:9092"
BRONZE_BASE = "s3a://bronze/cdc"
DLQ_BASE = "s3a://bronze/dlq"
CHECKPOINT_BASE = "s3a://spark-checkpoints/bronze"
WATERMARK_DELAY = "4 hours"

# All CDC topics (12 Debezium connectors) + 4 direct-event topics
# Kafka subscribePattern uses Java regex — dots must be escaped with \
TOPIC_PATTERN = (
    r"oltp\.public\..*|"
    r"operation_events|"
    r"price_overrides|"
    r"kitchen_events|"
    r"delivery_events"
)

# =============================================================================
# HELPERS
# =============================================================================

def topic_to_table_name(col_topic):
    """
    Extract logical table name from Kafka topic:
      'oltp.public.cafes' → 'cafes'
      'operation_events'  → 'operation_events'
    """
    return when(
        col_topic.startswith("oltp.public."),
        regexp_extract(col_topic, "oltp[.]public[.](.*)$", 1)
    ).otherwise(col_topic)

# =============================================================================
# CDC TABLE SCHEMAS (Debezium unwrapped after-state)
# =============================================================================
CDC_SCHEMAS = {
    "cafes": "cafe_id LONG, name STRING, city STRING, address STRING, status STRING, updated_at STRING",
    "employees": "employee_id LONG, full_name STRING, role STRING, cafe_id LONG, status STRING, hire_date STRING, updated_at STRING",
    "customers": "customer_id STRING, name STRING, email STRING, phone STRING, loyalty_tier STRING, created_at STRING, updated_at STRING",
    "customer_addresses": "address_id STRING, customer_id STRING, address_text STRING, is_default STRING, created_at STRING",
    "categories": "category_id LONG, name STRING",
    "ingredients": "ingredient_id LONG, name STRING, unit STRING, default_cost_per_unit STRING, default_shelf_life_days STRING, updated_at STRING",
    "menu_items": "item_id LONG, name STRING, category_id LONG, selling_price STRING, is_active STRING, updated_at STRING",
    "recipe_ingredients": "item_id LONG, ingredient_id LONG, qty_per_unit STRING",
    "orders": "order_id STRING, cafe_id LONG, customer_id STRING, address_id STRING, order_type STRING, status STRING, created_at STRING, updated_at STRING, waiter_id LONG, driver_id LONG, estimated_delivery_time STRING, actual_delivery_time STRING",
    "order_lines": "line_id STRING, order_id STRING, item_id LONG, base_price STRING, discount_pct STRING, final_price STRING, quantity LONG, created_at STRING",
    "order_reviews": "review_id STRING, order_id STRING, employee_id LONG, rating LONG, comment STRING, created_at STRING",
    "inventory_movements": "movement_id LONG, cafe_id LONG, ingredient_id LONG, movement_type STRING, quantity STRING, order_line_id STRING, expiration_date STRING, reference_id STRING, created_at STRING",
}

# =============================================================================
# VALIDATION RULES — SQL expressions, TRUE = valid
# Models are defined with explicit CASTs because JSON integers may come
# through as strings when parsed generically.
# =============================================================================
VALIDATION_RULES = {
    "cafes":
        "cafe_id IS NOT NULL AND name IS NOT NULL "
        "AND status IN ('OPEN','RENOVATION','CLOSED')",
    "employees":
        "employee_id IS NOT NULL AND full_name IS NOT NULL "
        "AND role IN ('COOK','WAITER','COURIER','ADMIN','MANAGER')",
    "customers":
        "customer_id IS NOT NULL",
    "customer_addresses":
        "address_id IS NOT NULL AND customer_id IS NOT NULL",
    "categories":
        "category_id IS NOT NULL AND name IS NOT NULL",
    "ingredients":
        "ingredient_id IS NOT NULL",
    "menu_items":
        "item_id IS NOT NULL AND name IS NOT NULL",
    "recipe_ingredients":
        "item_id IS NOT NULL AND ingredient_id IS NOT NULL",
    "orders":
        "order_id IS NOT NULL AND cafe_id IS NOT NULL AND customer_id IS NOT NULL "
        "AND status IN ('CREATED','PAID','PREPARING','READY',"
        "'DISPATCHED','PICKED_UP','COMPLETED','CANCELLED') "
        "AND order_type IN ('DINE_IN','PICKUP','DELIVERY')",
    "order_lines":
        "line_id IS NOT NULL AND order_id IS NOT NULL "
        "AND CAST(quantity AS BIGINT) > 0 "
        "AND CAST(base_price AS DECIMAL(14,2)) >= 0",
    "order_reviews":
        "review_id IS NOT NULL AND order_id IS NOT NULL "
        "AND CAST(rating AS INT) BETWEEN 0 AND 5",
    "inventory_movements":
        "movement_id IS NOT NULL "
        "AND movement_type IN ('RECEIPT','USAGE','WASTE','ADJUSTMENT') "
        "AND CAST(quantity AS DECIMAL(20,4)) != 0",
    # Direct-event topics — minimal checks
    "operation_events":
        "event_id IS NOT NULL",
    "price_overrides":
        "1 = 1",
    "kitchen_events":
        "1 = 1",
    "delivery_events":
        "1 = 1",
}

# Direct-event topic schemas (generator sends raw JSON, not Debezium envelope)
DIRECT_EVENT_SCHEMAS = {
    "operation_events":
        "event_id STRING, entity_type STRING, event_type STRING, "
        "entity_id STRING, employee_id BIGINT, occurred_at STRING, "
        "is_manual_override BOOLEAN",
    # price_overrides, kitchen_events, delivery_events — currently unused;
    # stored as raw value_json with pass-through validation (1=1)
}

# =============================================================================
# SPARK SESSION
# =============================================================================

def build_spark(batch_mode=False):
    """Create a SparkSession with Iceberg extensions already configured
    via spark-defaults.conf. No extra config needed here."""
    builder = SparkSession.builder \
        .appName("Bronze CDC Ingestion") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .config("spark.sql.adaptive.enabled", "true")
    if batch_mode:
        builder = builder.config("spark.sql.streaming.schemaInference", "true")
    return builder.getOrCreate()


def table_schema_ddl(table_name):
    """Return the DDL string for a table's struct schema."""
    # Check CDC schemas first
    ddl = CDC_SCHEMAS.get(table_name)
    if ddl:
        return ddl
    # Check direct-event schemas
    ddl = DIRECT_EVENT_SCHEMAS.get(table_name)
    if ddl:
        return ddl
    # Generic fallback — parse value as JSON string, let Spark infer
    return "value STRING"


# =============================================================================
# JSON VALUE PARSING
# =============================================================================

def enrich_base_df(kafka_df):
    """
    Takes raw Kafka DataFrame and produces an enriched DataFrame with:
        - table_name    (extracted from topic)
        - event_ts      (watermark column, from Kafka timestamp)
        - kafka_key     (raw key as string)
        - value_json    (raw value as JSON string)
        - kafka_partition, kafka_offset, kafka_timestamp
    """
    df = kafka_df \
        .select(
            col("key").cast(StringType()).alias("kafka_key"),
            col("value").cast(StringType()).alias("value_json"),
            col("topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )

    df = df.withColumn("table_name", topic_to_table_name(col("topic")))
    # Kafka timestamp column is already TimestampType — rename for watermark
    df = df.withColumn("event_ts", col("kafka_timestamp"))

    return df


# =============================================================================
# PER-MICROBATCH PROCESSING
# =============================================================================

def process_microbatch(df, epoch_id):
    """
    foreachBatch callback.
    For each micro-batch:
      1. Parse JSON value per-table
      2. Validate against business rules
      3. Write valid → s3a://bronze/cdc/{table}/
      4. Write invalid → s3a://bronze/dlq/{table}/
    """
    if df.rdd.isEmpty():
        return

    # Collect distinct table_names in this micro-batch to avoid full scan per table
    tables = [r.table_name for r in df.select("table_name").distinct().collect()]

    for table_name in tables:
        table_df = df.filter(col("table_name") == table_name)
        if table_df.rdd.isEmpty():
            continue

        # --- Parse JSON value for this table ---
        schema_ddl = table_schema_ddl(table_name)
        parsed_df = table_df.withColumn(
            "record",
            from_json(col("value_json"), schema_ddl)
        )
        # Flatten: bring record.* into top-level columns for validation
        parsed_df = parsed_df.select("*", "record.*").drop("record")

        # --- Validate ---
        rule = VALIDATION_RULES.get(table_name, "1 = 1")
        validated_df = parsed_df.withColumn(
            "_valid",
            expr(f"CASE WHEN ({rule}) THEN TRUE ELSE FALSE END")
        )

        # Treat parse failures (null struct) as invalid
        validated_df = validated_df.withColumn(
            "_valid",
            when(col("_valid").isNull(), lit(False)).otherwise(col("_valid"))
        )

        # --- Split valid / invalid ---
        # Keep the raw value_json + envelope metadata in the output
        output_cols = [
            "table_name",
            "event_ts",
            "kafka_key",
            "value_json",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        ]

        valid_df = (validated_df
                    .filter(col("_valid"))
                    .select(*output_cols))
        dlq_df = (validated_df
                  .filter(~col("_valid"))
                  .withColumn("dlq_reason", lit(f"Failed rule: {rule}"))
                  .select(*output_cols, "dlq_reason"))

        # --- Write ---
        # Each table writes to its own directory: s3a://bronze/cdc/{table_name}/
        bronze_path = f"{BRONZE_BASE}/{table_name}"
        dlq_path = f"{DLQ_BASE}/{table_name}"

        if not valid_df.rdd.isEmpty():
            # Add partition_date column for Hive-style partitioning
            valid_df = valid_df.withColumn(
                "partition_date",
                to_date(col("event_ts"))
            )
            valid_df.write \
                .mode("append") \
                .partitionBy("partition_date") \
                .parquet(bronze_path)

        if not dlq_df.rdd.isEmpty():
            dlq_df.write \
                .mode("append") \
                .parquet(dlq_path)


# =============================================================================
# MAIN
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Bronze CDC Ingestion")
    parser.add_argument("--batch", action="store_true",
                        help="Run in batch mode (process available, then exit)")
    args = parser.parse_args()

    spark = build_spark(batch_mode=args.batch)
    spark.sparkContext.setLogLevel("ERROR")

    # --- Graceful shutdown signal handler ---

    def signal_handler(sig, frame):
        print(f"[*] Received signal {sig}. Initiating graceful shutdown...")
        try:
            spark.streams.active and [q.stop() for q in spark.streams.active]
        except Exception:
            pass
        try:
            spark.stop()
        except Exception:
            pass
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print("=== Bronze CDC Ingestion ===")
    print(f"  Kafka bootstrap : {KAFKA_BOOTSTRAP}")
    print(f"  Topic pattern   : {TOPIC_PATTERN}")
    print(f"  Bronze base     : {BRONZE_BASE}")
    print(f"  DLQ base        : {DLQ_BASE}")
    print(f"  Watermark delay : {WATERMARK_DELAY}")
    print(f"  Mode            : {'batch' if args.batch else 'streaming'}")

    try:
        if args.batch:
            # --- BATCH MODE: readStream + once trigger ---
            kafka_df = spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
                .option("subscribePattern", TOPIC_PATTERN) \
                .option("startingOffsets", "earliest") \
                .option("failOnDataLoss", "false") \
                .option("maxOffsetsPerTrigger", 50000) \
                .load()

            enriched_df = enrich_base_df(kafka_df)

            query = enriched_df \
                .writeStream \
                .foreachBatch(process_microbatch) \
                .option("checkpointLocation", CHECKPOINT_BASE) \
                .trigger(once=True) \
                .start()

            query.awaitTermination()
            print("Bronze batch complete.")
        else:
            # --- STREAMING MODE ---
            reader = spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
                .option("subscribePattern", TOPIC_PATTERN) \
                .option("startingOffsets", "earliest") \
                .option("failOnDataLoss", "false") \
                .option("maxOffsetsPerTrigger", 50000)

            kafka_df = reader.load()
            enriched_df = enrich_base_df(kafka_df)
            watermarked_df = enriched_df \
                .withWatermark("event_ts", WATERMARK_DELAY)

            query = watermarked_df \
                .writeStream \
                .foreachBatch(process_microbatch) \
                .option("checkpointLocation", CHECKPOINT_BASE) \
                .trigger(processingTime="10 seconds") \
                .start()

            query.awaitTermination()
    finally:
        print("[*] Bronze process shutting down...")
        try:
            for q in spark.streams.active:
                q.stop()
        except Exception:
            pass
        spark.stop()
        print("[*] Spark stopped. Exiting.")


if __name__ == "__main__":
    main()
