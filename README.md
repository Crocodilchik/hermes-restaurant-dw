# Hermes Restaurant Data Warehouse

End-to-end data warehouse for a restaurant chain network, implementing modern data engineering practices: CDC (Change Data Capture), streaming ETL, data lakehouse architecture, and Kimball dimensional modeling with SCD Type 2.

## Architecture

### Data Flow

```
Generator (Python) → PostgreSQL (OLTP) → Debezium CDC → Redpanda (Kafka)
    ↓
Bronze Layer (Spark Structured Streaming → Parquet in MinIO)
    ↓
Silver Layer (Spark → Apache Iceberg via Hive Metastore, with SCD2)
    ↓
Gold Layer (dbt + DuckDB → Kimball Star Schema + KPIs)
```

### Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| OLTP | PostgreSQL 16 | Transactional data source |
| CDC | Debezium (Kafka Connect) | Change Data Capture |
| Message Broker | Redpanda (Kafka-compatible) | Event streaming (16 topics) |
| Object Storage | MinIO (S3-compatible) | Data lake storage (Bronze + Silver) |
| Stream Processing | Apache Spark 3.5.1 | ETL — Bronze and Silver layers |
| Table Format | Apache Iceberg 1.8.1 | ACID tables with schema evolution |
| Metastore | Hive Metastore | Iceberg catalog |
| Transformation | dbt (data build tool) | Gold layer transformations |
| Analytics DB | DuckDB | In-process OLAP database |

### Data Topology

| Layer | Format | Write Mode | Tables |
|---|---|---|---|
| Bronze | Parquet (MinIO) | APPEND-only | 13 |
| Silver | Apache Iceberg (MinIO) | MERGE / APPEND / SCD2 | 14 |
| Gold | DuckDB (materialized) | Full refresh / incremental | 33 |

### Infrastructure Services

| Service | Port | Purpose |
|---|---|---|
| PostgreSQL (OLTP) | 5432 | Source transactional database |
| Debezium Connect | 8083 | CDC connector management |
| Redpanda (Kafka) | 9092 | Message broker |
| MinIO API | 9000 | S3-compatible object store |
| MinIO Console | 9001 | Web UI for MinIO |
| Spark Master UI | 8080 | Spark cluster monitoring |
| Spark Worker UI | 8081 | Worker monitoring |
| Spark Master | 7077 | Cluster coordination |
| Hive Metastore DB | 5433 | Metastore backing database |
| Hive Metastore | 9083 | Iceberg catalog service |

## Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.11+
- dbt-core with DuckDB adapter

### Installation

```bash
# Clone the repository
git clone https://github.com/yourusername/hermes-restaurant-dw.git
cd hermes-restaurant-dw

# Start all infrastructure services
docker compose up -d

# Wait for services to be ready (~60 seconds)
docker ps | grep -E "redpanda|minio|spark-master|hive-metastore|postgres"

# Generate test data (10K orders, 6 months)
python generator.py --seed 42

# Run Bronze layer — Kafka CDC events → Parquet in MinIO
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  /opt/spark/work-dir/05_spark_bronze.py --batch

# Run Silver layer — Parquet → Iceberg tables with SCD2
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  --driver-memory 4g \
  /opt/spark/work-dir/06_spark_silver.py --batch

# Run dbt transformations — Gold layer (dimensions, facts, KPIs)
cd dbt_project
dbt run --full-refresh
dbt test
```

## Key Features

### Data Quality

- **Error Injection**: ~5% of records contain intentional errors: NULL values, duplicate primary keys, future timestamps, negative prices, invalid state transitions — testing ETL resilience end-to-end
- **Dead Letter Queue**: Invalid records captured in `s3a://bronze/dlq/` for audit and debugging
- **Validation**: 13 tables validated before writing to Bronze; each Silver table uses quality filters (NULL defaults, deduplication via `ROW_NUMBER()`, timestamp correction, price median replacement)
- **SCD Type 2**: Full history tracking for 5 dimension tables — cafes, customers, employees, menu items, ingredients — with `valid_from` / `valid_to` / `is_current` logic
- **198 dbt tests**: 100% pass rate — not_null (126), unique (25), relationships/FK (23), business logic (18), SCD2 integrity (6)
- **Referential integrity**: Verified via relationship tests; 0 orphaned reviews, 0 orphaned order lifecycle records

### KPI Metrics

The Gold layer computes 6 business KPIs:

| KPI | Rows | Description |
|---|---|---|
| `kpi_prep_time` | 1,801 | Average preparation time per cafe per day — avg 2.47 min |
| `kpi_revenue_with_cogs` | 1,810 | Revenue, COGS, and margin analysis — net revenue ~156.2M, 70.33% margin |
| `kpi_delay_deficit_correlation` | 10 | Pearson correlation between delivery delays and ingredient waste per cafe |
| `kpi_cancellation_funnel` | 10 | Order cancellation funnel by stage per cafe |
| `kpi_spoilage_risk` | 300 | Ingredient spoilage risk index with prescriptive actions (cafe x ingredient) |
| `kpi_bottleneck_index` | 4,766 | Hourly delivery bottleneck analysis |

### Data Volume

| Metric | Value |
|---|---|
| Orders generated | 10,000 |
| Fact sales rows | 103,249 |
| Inventory movements | 48,159 |
| Operation events | 53,902 |
| Order status transitions | 227,664 |
| Total Gold layer rows | ~250,000 |
| Time range | 2026-01-01 to 2026-07-04 (6 months) |

### Key Metrics at a Glance

| Metric | Value |
|---|---|
| Net revenue | ~156.2M |
| Gross margin | 70.33% |
| Avg prep time | 2.47 min |
| Cancellation rate | 0.04% |
| dbt test pass rate | 198/198 (100%) |
| dbt models | 33/33 built successfully |

## Project Structure

```
hermes-restaurant-dw/
├── generator.py                  # Data generator — 10K orders, async, error injection
├── 05_spark_bronze.py            # Bronze layer — Kafka → Parquet (streaming/batch)
├── 06_spark_silver.py            # Silver layer — Parquet → Iceberg with SCD2
├── docker-compose.yml            # Full infrastructure (7 services + 3 init containers)
├── task.md                       # Original task specification
├── generator.md                  # Generator documentation (482 lines)
├── spark.md                      # Spark layers documentation (992 lines)
├── dbt.md                        # dbt project documentation (1,020 lines)
├── results.md                    # Pipeline execution results and analysis
├── LICENSE                       # MIT License
├── .gitignore
├── init/
│   ├── oltp/
│   │   └── 01_oltp_schema.sql    # PostgreSQL OLTP schema
│   ├── debezium/
│   │   ├── register-connectors.sh
│   │   └── register-connectors-decomposed.sh
│   └── hive/
│       ├── Dockerfile
│       ├── hive-site.xml
│       └── postgresql-42.7.4.jar
└── dbt_project/
    ├── dbt_project.yml           # dbt configuration
    ├── profiles.yml              # DuckDB connection with MinIO/S3 settings
    ├── kpi_dashboard.ipynb       # Jupyter notebook for KPI visualization
    ├── models/
    │   ├── stage/                # 14 staging models (views)
    │   ├── dim/                  # 7 dimension models — SCD2 tables
    │   ├── fact/                 # 6 fact models
    │   ├── kpi/                  # 6 KPI models
    │   └── schema.yml            # Model documentation and tests
    ├── tests/                    # Custom dbt tests (business logic)
    ├── macros/                   # Reusable macros (surrogate_key, silver_source)
    ├── snapshots/                # Historical snapshots
    └── target/
        └── analytics.duckdb      # Output DuckDB database
```

### Model Inventory

**Staging (14 views)**: `stg_cafes`, `stg_categories`, `stg_customers`, `stg_customer_addresses`, `stg_employees`, `stg_ingredients`, `stg_inventory_movements`, `stg_menu_items`, `stg_operation_events`, `stg_order_lines`, `stg_order_reviews`, `stg_orders`, `stg_orders_all_transitions`, `stg_recipe_ingredients`

**Dimensions (7 tables, SCD2)**: `dim_address`, `dim_cafe`, `dim_customer`, `dim_date`, `dim_employee`, `dim_ingredient`, `dim_menu_item`

**Facts (6 tables)**: `fact_sales`, `fact_inventory_movements`, `fact_inventory_balance`, `fact_operation_log`, `fact_order_lifecycle`, `fact_reviews`

**KPIs (6 tables)**: `kpi_prep_time`, `kpi_revenue_with_cogs`, `kpi_delay_deficit_correlation`, `kpi_cancellation_funnel`, `kpi_spoilage_risk`, `kpi_bottleneck_index`

## Testing

```bash
# Run all dbt tests (198 tests)
cd dbt_project
dbt test

# Expected: 198/198 tests pass
```

### Test Types

| Type | Count | Description |
|---|---|---|
| `not_null` | 126 | Key fields must not be NULL |
| `unique` | 25 | Surrogate keys and natural keys must be unique |
| `relationships` | 23 | Foreign key referential integrity between dim and fact tables |
| Business logic | 18 | Custom tests: margin calculation, prep duration, SCD2 integrity |
| SCD2 | 6 | `valid_from` / `valid_to` / `is_current` invariants |

## Performance

All measurements from a full pipeline run (seed = 42).

| Stage | Duration | Details |
|---|---|---|
| Generator | ~37s | 10K orders, ~34.5K lines, 5% errors injected |
| Bronze | ~400s | 13 tables to MinIO (Parquet, with partitioning) |
| Silver | ~31s | 13 tables → 14 Iceberg tables via Hive Metastore |
| dbt run | ~15s | 33 models (14 views + 13 tables + 6 incremental) |
| dbt test | ~9s | 198 tests |
| **Total** | **~490s** | End-to-end pipeline |

## Documentation

- `generator.md` — Data generator: architecture, async pipeline, error injection, CDC event generation, command-line interface
- `spark.md` — Spark layers: Bronze (Kafka → Parquet) and Silver (Parquet → Iceberg/SCD2), streaming vs. batch modes, validation rules
- `dbt.md` — dbt project: staging models, SCD2 dimensions, fact tables with Point-in-Time joins, KPI calculations, test strategy
- `results.md` — Full pipeline execution results: row counts, data quality metrics, KPI analysis, business insights

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, pull request guidelines, code style, and testing requirements.

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.

## Acknowledgments

- Apache Spark, Iceberg, and Kafka communities
- dbt Labs
- DuckDB team
- MinIO project
- PostgreSQL Global Development Group
