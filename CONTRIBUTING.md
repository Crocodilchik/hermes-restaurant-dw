# Contributing to Hermes Restaurant Data Warehouse

Thank you for your interest in contributing to this project!

## Reporting Bugs

If you find a bug, please open an issue with:

- Clear description of the problem
- Steps to reproduce
- Expected vs actual behavior
- Environment details (OS, Docker version, Python version)
- Any relevant log output (dbt logs, Spark logs, Docker logs)

## Feature Requests

Have an idea for a new feature? Open an issue describing:

- The problem you're trying to solve
- Proposed solution
- Alternatives considered
- Impact on existing pipeline stages

## Development Setup

1. Fork the repository
2. Clone your fork:
   ```bash
   git clone https://github.com/yourusername/hermes-restaurant-dw.git
   cd hermes-restaurant-dw
   ```
3. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
4. Start all infrastructure services:
   ```bash
   docker compose up -d
   ```
5. Wait for services to be healthy (~60 seconds):
   ```bash
   docker ps | grep -E "redpanda|minio|spark-master|hive-metastore|postgres"
   ```
6. Generate test data and run the pipeline to verify:
   ```bash
   python generator.py --seed 42
   docker exec spark-master /opt/spark/bin/spark-submit \
     --master local[1] /opt/spark/work-dir/05_spark_bronze.py --batch
   docker exec spark-master /opt/spark/bin/spark-submit \
     --master local[1] --driver-memory 4g /opt/spark/work-dir/06_spark_silver.py --batch
   cd dbt_project && dbt run --full-refresh && dbt test
   ```
7. Make your changes
8. Run tests to verify nothing is broken:
   ```bash
   cd dbt_project
   dbt test
   ```
9. Submit a pull request

## Code Style

### Python
- Follow PEP 8
- Use type hints where practical
- Keep functions small and focused
- Use `asyncio` patterns consistent with `generator.py`

### SQL (dbt models)
- Use lowercase SQL keywords (`select`, `from`, `where`, `join`)
- Indent with 2 spaces
- Use CTEs (`with ... as (...)`) for readability
- Follow dbt best practices: https://docs.getdbt.com/guides/best-practices
- Add column descriptions in `schema.yml`

### dbt-specific guidelines
- Staging models: lightweight views reading from Iceberg sources, no transformations beyond column aliasing
- Dimension models: follow SCD2 pattern — `valid_from`, `valid_to`, `is_current`, surrogate key
- Fact models: use Point-in-Time joins against SCD2 dimensions
- KPI models: materialized as tables, documented in `schema.yml` with business descriptions

## Pull Request Process

1. Ensure your PR description clearly describes the problem and solution
2. Include relevant test results (`dbt test` output)
3. Update documentation if you change behavior:
   - `generator.md` for generator changes
   - `spark.md` for Spark layer changes
   - `dbt.md` for dbt model changes
   - `results.md` for significant pipeline output changes
4. All PRs must pass CI (dbt test, schema validation)
5. At least one approving review is required before merge

## Testing

All changes must pass existing tests:

```bash
cd dbt_project
dbt test
```

Expected: **198/198 tests pass**. If your change adds new models, add corresponding tests in `schema.yml`:

- `not_null` tests on primary/surrogate keys
- `unique` tests on surrogate keys and natural keys
- `relationships` tests on foreign key columns pointing to dimension tables
- Custom tests in `tests/` for business logic validation

## Project Architecture

Before contributing, familiarize yourself with the data flow:

```
Generator → PostgreSQL → Debezium CDC → Redpanda (Kafka)
                                              ↓
                                 Spark Streaming (Bronze)
                                              ↓
                                   Parquet in MinIO
                                              ↓
                                 Spark (Silver + SCD2)
                                              ↓
                               Iceberg tables + Hive Metastore
                                              ↓
                                 dbt + DuckDB (Gold)
                                              ↓
                                    KPIs + Analytics
```

Key constraints to keep in mind:

- All services run in Docker; no local service dependencies
- CDC events flow through Redpanda topics; schema changes must be reflected in Debezium connector configs
- SCD2 dimensions require `valid_from`/`valid_to` logic; new dimension tables must follow this pattern
- Facts join dimensions via Point-in-Time logic: `valid_from <= event_time AND (valid_to IS NULL OR valid_to > event_time)`

## License

By contributing, you agree that your contributions will be licensed under the MIT License.
