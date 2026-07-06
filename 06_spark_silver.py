#!/usr/bin/env python3
"""
06_spark_silver.py — Silver Layer: Bronze Parquet → Iceberg Tables

SCD Type 2: cafes, employees, menu_items, ingredients
MERGE INTO : orders, order_lines, order_reviews, inventory_movements
Append     : customers, customer_addresses, categories, recipe_ingredients, operation_events

Total: 13 Iceberg tables in hive.default namespace.
Usage: spark-submit 06_spark_silver.py [--batch]
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, from_json, coalesce,
    row_number, sha2, concat,
)
from pyspark.sql.window import Window
from pyspark.sql.types import TimestampType
from pyspark.sql.utils import AnalysisException

# =============================================================================
BRONZE_BASE = "s3a://bronze/cdc"
CATALOG = "hive"
NS = "hive.default"

# Iceberg table names (canonical)
TABLE_NAME_MAP = {
    "cafes": "dim_cafe", "employees": "dim_employee", "menu_items": "dim_menu_item",
    "ingredients": "dim_ingredient", "customers": "dim_customer",
    "customer_addresses": "dim_address", "categories": "dim_category",
    "recipe_ingredients": "recipe_ingredients",
    "orders": "orders", "order_lines": "order_lines",
    "order_reviews": "order_reviews", "inventory_movements": "inventory_movements",
    "operation_events": "operation_events",
}

SCD2_TABLES = ["cafes", "employees", "menu_items", "ingredients"]
MERGE_TABLES = ["orders", "order_lines", "order_reviews", "inventory_movements"]
APPEND_TABLES = ["customers", "customer_addresses", "categories",
                 "recipe_ingredients", "operation_events"]

# natural keys (composite keys stored as comma-separated string)
NK = {
    "cafes": "cafe_id", "employees": "employee_id", "menu_items": "item_id",
    "ingredients": "ingredient_id", "orders": "order_id", "order_lines": "line_id",
    "order_reviews": "review_id", "inventory_movements": "movement_id",
    "customers": "customer_id", "customer_addresses": "address_id",
    "categories": "category_id", "recipe_ingredients": "item_id,ingredient_id",
    "operation_events": "event_id",
}

# columns whose change triggers a new SCD2 version
SCD2_COLS = {
    "cafes": ["name", "city", "address", "status"],
    "employees": ["full_name", "role", "cafe_id", "status", "hire_date"],
    "menu_items": ["name", "category_id", "selling_price", "is_active"],
    "ingredients": ["name", "unit", "default_cost_per_unit", "default_shelf_life_days"],
}

# columns to EXCLUDE from target tables (Kafka/CDC metadata)
META_EXCLUDE = {"table_name", "event_ts", "kafka_key",
                "kafka_offset", "kafka_partition", "kafka_timestamp"}

# JSON schemas for parsing value_json from Bronze Parquet
SCHEMAS = {
    "cafes": "cafe_id LONG, name STRING, city STRING, address STRING, status STRING, updated_at STRING",
    "employees": "employee_id LONG, full_name STRING, role STRING, cafe_id LONG, status STRING, hire_date STRING, updated_at STRING",
    "menu_items": "item_id LONG, name STRING, category_id LONG, selling_price STRING, is_active STRING, updated_at STRING",
    "ingredients": "ingredient_id LONG, name STRING, unit STRING, default_cost_per_unit STRING, default_shelf_life_days STRING, updated_at STRING",
    "orders": "order_id STRING, cafe_id LONG, customer_id STRING, address_id STRING, order_type STRING, status STRING, created_at STRING, updated_at STRING, waiter_id LONG, driver_id LONG, estimated_delivery_time STRING, actual_delivery_time STRING",
    "order_lines": "line_id STRING, order_id STRING, item_id LONG, base_price STRING, discount_pct STRING, final_price STRING, quantity LONG, created_at STRING",
    "order_reviews": "review_id STRING, order_id STRING, employee_id LONG, rating LONG, comment STRING, created_at STRING",
    "inventory_movements": "movement_id LONG, cafe_id LONG, ingredient_id LONG, movement_type STRING, quantity DOUBLE, order_line_id STRING, expiration_date STRING, reference_id STRING, created_at STRING",
    "customers": "customer_id STRING, name STRING, email STRING, phone STRING, loyalty_tier STRING, created_at STRING, updated_at STRING",
    "customer_addresses": "address_id STRING, customer_id STRING, address_text STRING, is_default STRING, created_at STRING",
    "categories": "category_id LONG, name STRING",
    "recipe_ingredients": "item_id LONG, ingredient_id LONG, qty_per_unit STRING",
    "operation_events": "event_id STRING, entity_type STRING, event_type STRING, entity_id STRING, employee_id STRING, details STRING, is_manual_override STRING, occurred_at STRING",
}

# Iceberg DDL reference (tables created via writeTo, DDL shown for schema reference)
ICEBERG_DDL = {
    "dim_cafe": "(cafe_id BIGINT, name STRING, city STRING, address STRING, status STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN)",
    "dim_employee": "(employee_id BIGINT, full_name STRING, role STRING, cafe_id BIGINT, status STRING, hire_date STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN)",
    "dim_menu_item": "(item_id BIGINT, name STRING, category_id BIGINT, selling_price STRING, is_active STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN)",
    "dim_ingredient": "(ingredient_id BIGINT, name STRING, unit STRING, default_cost_per_unit STRING, default_shelf_life_days STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN)",
    "dim_customer": "(customer_id STRING, name STRING, email STRING, phone STRING, loyalty_tier STRING, created_at STRING, updated_at STRING)",
    "dim_address": "(address_id STRING, customer_id STRING, address_text STRING, is_default STRING, created_at STRING)",
    "dim_category": "(category_id BIGINT, name STRING)",
    "recipe_ingredients": "(item_id BIGINT, ingredient_id BIGINT, qty_per_unit STRING)",
    "orders": "(order_id STRING, cafe_id BIGINT, customer_id STRING, address_id STRING, order_type STRING, status STRING, created_at STRING, updated_at STRING, waiter_id BIGINT, driver_id BIGINT, estimated_delivery_time STRING, actual_delivery_time STRING)",
    "order_lines": "(line_id STRING, order_id STRING, item_id BIGINT, base_price STRING, discount_pct STRING, final_price STRING, quantity BIGINT, created_at STRING)",
    "order_reviews": "(review_id STRING, order_id STRING, employee_id BIGINT, rating BIGINT, comment STRING, created_at STRING)",
    "inventory_movements": "(movement_id BIGINT, cafe_id BIGINT, ingredient_id BIGINT, movement_type STRING, quantity DOUBLE, order_line_id STRING, expiration_date STRING, reference_id STRING, created_at STRING)",
    "operation_events": "(event_id STRING, entity_type STRING, event_type STRING, entity_id STRING, employee_id STRING, details STRING, is_manual_override STRING, occurred_at STRING)",
    "order_status_transitions": "(order_id STRING, cafe_id BIGINT, customer_id STRING, address_id STRING, waiter_id BIGINT, driver_id BIGINT, order_type STRING, status STRING, created_at STRING, event_time TIMESTAMP)",
}


def nk_columns(table):
    """Return NK column names as a list, splitting composites like 'item_id,ingredient_id'."""
    return [c.strip() for c in NK[table].split(",")]


def data_columns(df, table):
    """Return column names to include in target table — exclude metadata, NK, _hash, updated_at."""
    nk_set = set(nk_columns(table))
    exclude = META_EXCLUDE | {"_hash", "updated_at"}
    return [c for c in df.columns if c not in exclude and c not in nk_set]


def build_spark():
    return SparkSession.builder \
        .appName("Silver Iceberg") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{CATALOG}.type", "hive") \
        .config(f"spark.sql.catalog.{CATALOG}.uri", "thrift://hive-metastore:9083") \
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", "s3a://silver/iceberg-warehouse/") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()


def read_bronze(spark, table):
    """Read bronze parquet, parse value_json into typed columns."""
    path = f"{BRONZE_BASE}/{table}"
    try:
        raw = spark.read.parquet(path)
    except AnalysisException:
        return None
    if raw.rdd.isEmpty():
        return None
    ddl = SCHEMAS.get(table)
    if not ddl:
        return raw.selectExpr("*", "value_json AS value")
    df = raw.withColumn("rec", from_json("value_json", ddl))
    cols = ["table_name", "event_ts", "kafka_key",
            "kafka_offset", "kafka_partition", "kafka_timestamp"]
    return df.select(*cols, "rec.*")


def handle_scd2(spark, table):
    """SCD Type 2 for dimension tables."""
    df = read_bronze(spark, table)
    if df is None:
        print(f"  [~] {table}: no bronze data")
        return
    fn = f"{NS}.{TABLE_NAME_MAP[table]}"
    nk = NK[table]
    tracked = SCD2_COLS[table]

    # Dedup: keep latest per NK
    w = Window.partitionBy(nk).orderBy(col("event_ts").desc())
    nd = df.withColumn("rn", row_number().over(w)).filter("rn=1").drop("rn")

    # Compute hash of tracked columns for change detection
    nd = nd.withColumn("_hash",
        sha2(concat(*[coalesce(col(c).cast("string"), lit("NULL")) for c in tracked]), 256))

    data_cols = data_columns(nd, table)  # columns for target (excludes NK, metadata)

    try:
        spark.table(fn)
        exists = True
    except AnalysisException:
        exists = False

    if not exists:
        # Create table: NK + SCD2 metadata + business columns
        # valid_from = source updated_at (business time), cast to TIMESTAMP
        valid_ts = col("updated_at").cast(TimestampType())
        out = nd.select(
            col(nk),
            valid_ts.alias("valid_from"),
            lit(None).cast(TimestampType()).alias("valid_to"),
            lit(True).alias("is_current"),
            *[col(c) for c in data_cols]
        )
        out_cached = out.persist()
        out_cached.writeTo(fn).tableProperty("format-version", "2").create()
        out_count = out_cached.count()
        print(f"  [+] {fn}: created ({out_count} rows)")
        out_cached.unpersist()
        return

    # Build current state: NK + hash of tracked cols + valid_from
    cur = spark.table(fn).filter("is_current = TRUE").select(
        col(nk).alias("_nk"),
        sha2(concat(*[coalesce(col(c).cast("string"), lit("NULL")) for c in tracked]), 256).alias("cur_hash"),
        col("valid_from").alias("cur_vf")
    )

    # Join new data with current state
    j = nd.alias("n").join(cur.alias("c"), col(f"n.{nk}") == col("c._nk"), "left")

    # Changed: new NK (no current row) OR hash differs
    changed = j.filter(col("c._nk").isNull() | (col("n._hash") != col("c.cur_hash")))

    if changed.rdd.isEmpty():
        print(f"  [~] {fn}: no changes")
        return

    # Close old current versions — set valid_to = new version's updated_at (business time)
    closable = changed.filter(col("c._nk").isNotNull()).select(
        col(f"n.{nk}").alias("close_nk"),
        col("n.updated_at").cast(TimestampType()).alias("close_ts")
    ).distinct()

    if not closable.rdd.isEmpty():
        closable.createOrReplaceTempView("_scd2_close")
        spark.sql(f"""
            MERGE INTO {fn} t
            USING _scd2_close s ON t.{nk} = s.close_nk AND t.is_current = TRUE
            WHEN MATCHED THEN UPDATE SET
                t.is_current = FALSE,
                t.valid_to = s.close_ts
        """)

    # Insert new versions (all changed rows: both new NKs + updated existing NKs)
    # Use source updated_at (business time) as valid_from
    ins = changed.select(
        col(f"n.{nk}").alias(nk),
        col("n.updated_at").cast(TimestampType()).alias("valid_from"),
        lit(None).cast(TimestampType()).alias("valid_to"),
        lit(True).alias("is_current"),
        *[col(f"n.{c}") for c in data_cols]
    )
    ins_cached = ins.persist()
    ins_count = ins_cached.count()
    if ins_count > 0:
        ins_cached.writeTo(fn).append()
        print(f"  [+] {fn}: appended {ins_count} new versions")
    ins_cached.unpersist()

    # --- Safety dedup: ensure at most one is_current=true per NK ---
    # Closes the blind-append gap: if the close MERGE above failed silently
    # (Iceberg snapshot isolation, temp-view visibility), duplicates appear.
    # This backstop finds any NK with >1 current row and closes all but the
    # one with the most recent valid_from.
    dup_check = spark.sql(f"""
        SELECT {nk}, COUNT(*) as current_cnt
        FROM {fn}
        WHERE is_current = TRUE
        GROUP BY {nk}
        HAVING COUNT(*) > 1
    """)
    if not dup_check.rdd.isEmpty():
        dup_n = dup_check.count()
        print(f"  [!] {fn}: {dup_n} NKs with duplicate is_current=true — deduping")
        dup_check.createOrReplaceTempView("_scd2_dup_nks")
        spark.sql(f"""
            MERGE INTO {fn} t
            USING (
                SELECT {nk}, MAX(valid_from) as keep_vf
                FROM {fn}
                WHERE is_current = TRUE
                GROUP BY {nk}
                HAVING COUNT(*) > 1
            ) s ON t.{nk} = s.{nk}
               AND t.is_current = TRUE
               AND t.valid_to IS NULL
            WHEN MATCHED AND t.valid_from < s.keep_vf THEN UPDATE SET
                t.is_current = FALSE,
                t.valid_to = CURRENT_TIMESTAMP()
        """)
        print(f"  [✓] {fn}: dedup complete — {dup_n} NK(s) cleaned")


def handle_merge(spark, table):
    """MERGE INTO for facts — upsert by natural key, exclude metadata."""
    df = read_bronze(spark, table)
    if df is None:
        print(f"  [~] {table}: no bronze data")
        return
    fn = f"{NS}.{TABLE_NAME_MAP[table]}"
    nk = NK[table]

    # Dedup: keep latest per NK
    w = Window.partitionBy(nk).orderBy(col("event_ts").desc())
    nd = df.withColumn("rn", row_number().over(w)).filter("rn=1").drop("rn")

    # Exclude metadata columns from target
    out_cols = [c for c in nd.columns if c not in META_EXCLUDE]
    nd_clean = nd.select(*out_cols)

    try:
        spark.table(fn)
        exists = True
    except AnalysisException:
        exists = False

    if not exists:
        nd_clean.writeTo(fn).tableProperty("format-version", "2").create()
        print(f"  [+] {fn}: created ({nd_clean.count()} rows)")
        return

    nd_clean.createOrReplaceTempView("_merge_src")
    set_clause = ",\n  ".join(
        [f"t.{c} = s.{c}" for c in out_cols if c != nk])
    spark.sql(f"""
        MERGE INTO {fn} t
        USING _merge_src s ON t.{nk} = s.{nk}
        WHEN MATCHED THEN UPDATE SET {set_clause}
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"  [+] {fn}: merged ({nd_clean.count()} rows)")


def handle_append(spark, table):
    """Append with dedup by natural key, target-side anti-join to prevent duplicates."""
    df = read_bronze(spark, table)
    if df is None:
        print(f"  [~] {table}: no bronze data")
        return
    fn = f"{NS}.{TABLE_NAME_MAP[table]}"
    nk_cols_list = nk_columns(table)  # handles composite NKs like "item_id,ingredient_id"

    # Dedup: keep latest per NK (source-side)
    w = Window.partitionBy(*nk_cols_list).orderBy(col("event_ts").desc())
    nd = df.withColumn("rn", row_number().over(w)).filter("rn=1").drop("rn")

    # Exclude metadata columns from target
    out_cols = [c for c in nd.columns if c not in META_EXCLUDE]
    out = nd.select(*out_cols)

    try:
        target = spark.table(fn)
        exists = True
    except AnalysisException:
        exists = False

    if not exists:
        out.writeTo(fn).tableProperty("format-version", "2").create()
        print(f"  [+] {fn}: created ({out.count()} rows)")
        return

    # Target-side dedup: anti-join to exclude rows whose NK already exists in target
    new_only = out.alias("s").join(
        target.select(*nk_cols_list).alias("t"),
        on=nk_cols_list,
        how="left_anti"
    )

    if new_only.rdd.isEmpty():
        print(f"  [~] {fn}: no new rows to append (all NKs already exist)")
        return

    new_only.writeTo(fn).append()
    print(f"  [+] {fn}: appended ({new_only.count()} rows)")

def handle_order_transitions(spark):
    """Read ALL CDC events from Bronze orders (not just latest) → APPEND to Silver.
    Preserves full order lifecycle — one row per (order_id, status, event_time)."""
    import pyspark.sql.types as T

    target_table = "hive.default.order_status_transitions"
    bronze_path = "s3a://bronze/cdc/orders/"

    try:
        raw = spark.read.parquet(bronze_path)
    except AnalysisException:
        print("  [~] order_status_transitions: no bronze data")
        return

    if raw.rdd.isEmpty():
        print("  [~] order_status_transitions: bronze empty")
        return

    ddl = SCHEMAS["orders"]
    parsed = raw.withColumn("rec", from_json("value_json", ddl)) \
        .select(
            col("event_ts"),
            col("kafka_key"),
            col("rec.order_id").cast("string").alias("order_id"),
            col("rec.cafe_id").cast("bigint").alias("cafe_id"),
            col("rec.customer_id").cast("string").alias("customer_id"),
            col("rec.address_id").cast("string").alias("address_id"),
            col("rec.waiter_id").cast("bigint").alias("waiter_id"),
            col("rec.driver_id").cast("bigint").alias("driver_id"),
            col("rec.order_type").cast("string").alias("order_type"),
            col("rec.status").cast("string").alias("status"),
            col("rec.created_at").cast("string").alias("created_at"),
            col("rec.updated_at").cast(T.TimestampType()).alias("event_time"),
        ).filter(
            col("order_id").isNotNull() & col("status").isNotNull() & col("event_time").isNotNull()
        )

    # Dedup exact-duplicate CDC events on (order_id, status, event_time, kafka_key)
    w = Window.partitionBy("order_id", "status", "event_time", "kafka_key") \
        .orderBy(col("event_ts").desc())
    deduped = parsed.withColumn("rn", row_number().over(w)).filter("rn=1").drop("rn")

    out_cols = ["order_id", "cafe_id", "customer_id", "address_id", "waiter_id",
               "driver_id", "order_type", "status", "created_at", "event_time"]
    out = deduped.select(*out_cols).persist()
    out_count = out.count()

    try:
        target = spark.table(target_table)
        exists = True
    except AnalysisException:
        exists = False

    if not exists:
        out.writeTo(target_table).tableProperty("format-version", "2").create()
        print(f"  [+] {target_table}: created ({out_count} rows)")
        out.unpersist()
        return

    # LEFT ANTI JOIN to avoid inserting rows already present
    nk_keys = ["order_id", "status", "event_time"]
    new_only = out.alias("s").join(
        target.select(*nk_keys).alias("t"),
        on=nk_keys,
        how="left_anti"
    ).persist()
    new_count = new_only.count()

    if new_count > 0:
        new_only.writeTo(target_table).append()
        print(f"  [+] {target_table}: appended {new_count} new rows ({(out_count - new_count)} already present)")
    else:
        print(f"  [~] {target_table}: all {out_count} rows already present")

    out.unpersist()
    new_only.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", action="store_true")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")

    print("=== Silver Transform ===")
    print(f"  Catalog : {CATALOG}")
    print(f"  Namespace: {NS}")
    print(f"  Mode    : {'batch' if args.batch else 'batch (single pass)'}")

    print("\n--- SCD2 Tables ---")
    for t in SCD2_TABLES:
        handle_scd2(spark, t)

    print("\n--- MERGE Tables ---")
    for t in MERGE_TABLES:
        handle_merge(spark, t)

    print("\n--- order_status_transitions (CDC changelog) ---")
    handle_order_transitions(spark)

    print("\n--- APPEND Tables ---")
    for t in APPEND_TABLES:
        handle_append(spark, t)

    print("\n=== Iceberg Tables Registered ===")
    spark.sql(f"SHOW TABLES IN {NS}").show(20, False)

    spark.stop()
    print("\nDone.")


if __name__ == "__main__":
    main()
