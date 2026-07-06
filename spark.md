# Документация Spark-слоёв: Bronze и Silver

> **Проект:** Cafe Chain Data Warehouse (hermes-restaurant-dw)
> **Скрипты:** `05_spark_bronze.py`, `06_spark_silver.py`
> **Версия:** Apache Spark 3.5.1 + Iceberg 1.8.1 + Kafka 3.5.1

---

## 1. Обзор архитектуры (Overview)

### 1.1 Назначение слоёв

| Слой | Вход | Выход | Скрипт | Режим |
|---|---|---|---|---|
| **Bronze** | Redpanda (16 Kafka topics) | Parquet в MinIO (`s3a://bronze/cdc/`) | `05_spark_bronze.py` | Streaming / Batch |
| **Silver** | Bronze Parquet | Iceberg-таблицы (`hive.default.*`) | `06_spark_silver.py` | Batch (single pass) |

### 1.2 Технологический стек

| Компонент | Технология | Версия |
|---|---|---|
| **Оркестрация** | Apache Spark (Structured Streaming) | 3.5.1 |
| **Сообщения** | Redpanda (Kafka-совместимый) / Debezium CDC | — |
| **Хранилище Bronze** | MinIO (S3-совместимое) + Apache Parquet | — |
| **Хранилище Silver** | Apache Iceberg (формат таблиц) + Hive Metastore | 1.8.1 |
| **Метаданные** | Hive Metastore (Thrift) | порт 9083 |
| **S3-клиент** | Hadoop S3A (path-style access) | hadoop-aws 3.3.4 |

### 1.3 Поток данных (Data Flow)

```
┌──────────┐     CDC Events      ┌─────────────┐    Parquet     ┌──────────────┐
│ Redpanda │ ──────────────────→ │   BRONZE    │ ────────────→  │   SILVER     │
│   (16    │   Debezium JSON     │ 05_spark_   │  parse +      │ 06_spark_    │
│  topics) │   + raw events      │ bronze.py   │  validate     │ silver.py    │
└──────────┘                     └─────────────┘               └──────────────┘
                                       │                              │
                                       ▼                              ▼
                                s3a://bronze/                hive.default.*
                                cdc/{table}/              (Iceberg tables)
                                dlq/{table}/                   │
                                                              ▼
                                                     ┌──────────────┐
                                                     │    GOLD      │
                                                     │  dbt_project │
                                                     └──────────────┘
```

**16 Kafka-топиков:**
- 12 Debezium CDC-топиков: `oltp.public.cafes`, `oltp.public.employees`, `oltp.public.customers`, `oltp.public.customer_addresses`, `oltp.public.categories`, `oltp.public.ingredients`, `oltp.public.menu_items`, `oltp.public.recipe_ingredients`, `oltp.public.orders`, `oltp.public.order_lines`, `oltp.public.order_reviews`, `oltp.public.inventory_movements`
- 4 прямых событийных топика: `operation_events`, `price_overrides`, `kitchen_events`, `delivery_events`

---

## 2. Bronze Layer (`05_spark_bronze.py`)

### 2.1 Назначение

Читает CDC-события из Redpanda (Kafka), валидирует записи по бизнес-правилам и записывает результат в MinIO:

- **Валидные записи** → `s3a://bronze/cdc/{table_name}/` (Parquet)
- **Невалидные записи** → `s3a://bronze/dlq/{table_name}/` (Dead Letter Queue)

### 2.2 Архитектура

```
Kafka topics ──→ readStream  ──→ enrich_base_df() ──→ foreachBatch() ──→ Parquet
                    │                  │                      │
                    │                  ├─ table_name          ├─ parse JSON per-table
                    │                  ├─ event_ts            ├─ validate (VALIDATION_RULES)
                    │                  ├─ kafka_key           ├─ split valid / invalid
                    │                  ├─ value_json          └─ write to bronze/dlq
                    │                  └─ kafka_metadata
                    │
            subscribePattern
            (16 topics via regex)
```

### 2.3 Конфигурация Kafka Consumer

```python
KAFKA_BOOTSTRAP = "redpanda:9092"
TOPIC_PATTERN = r"oltp\.public\..*|operation_events|price_overrides|kitchen_events|delivery_events"

# Batch mode (--batch):
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribePattern", TOPIC_PATTERN)       # regex-подписка на все 16 топиков
    .option("startingOffsets", "earliest")            # читаем с самого начала
    .option("failOnDataLoss", "false")                # не падать при потере данных
    .option("maxOffsetsPerTrigger", 50000)            # до 50K сообщений за микро-батч
    .load()

# Streaming mode:
# Добавляется watermark и processing trigger
watermarked_df = enriched_df.withWatermark("event_ts", "4 hours")
query = watermarked_df.writeStream \
    .trigger(processingTime="10 seconds")             # микро-батч каждые 10 сек
    .start()
```

**Параметры:**
| Параметр | Значение | Описание |
|---|---|---|
| `bootstrap.servers` | `redpanda:9092` | Kafka bootstrap |
| `subscribePattern` | regex на 16 топиков | Подписка по паттерну (Java regex) |
| `startingOffsets` | `earliest` | Читать с начала лога |
| `failOnDataLoss` | `false` | Не аварийно завершаться при потере смещений |
| `maxOffsetsPerTrigger` | `50000` | Лимит сообщений на микро-батч |
| `watermark` | `4 hours` | Допустимое запаздывание событий |

### 2.4 Проверка состояния (Checkpoint Management)

Checkpoint хранится в MinIO: **`s3a://spark-checkpoints/bronze/`**

Checkpoint отслеживает:
- Kafka offset каждого партишена
- Прогресс обработки микро-батчей
- Состояние watermark (в streaming mode)

**Очистка checkpoint (при необходимости полного перезапуска):**
```bash
docker exec spark-master mc rm --recursive local/spark-checkpoints/bronze/
```

### 2.5 Извлечение имени таблицы из топика

```python
def topic_to_table_name(col_topic):
    """oltp.public.cafes → cafes; operation_events → operation_events"""
    return when(
        col_topic.startswith("oltp.public."),
        regexp_extract(col_topic, "oltp[.]public[.](.*)$", 1)
    ).otherwise(col_topic)
```

### 2.6 Валидация записей (Validation Rules)

Каждая таблица имеет набор бизнес-правил — SQL-выражений, возвращающих `TRUE` для валидных записей:

```python
VALIDATION_RULES = {
    "cafes":       "cafe_id IS NOT NULL AND name IS NOT NULL AND status IN ('OPEN','RENOVATION','CLOSED')",
    "orders":      "order_id IS NOT NULL AND cafe_id IS NOT NULL AND customer_id IS NOT NULL "
                   "AND status IN ('CREATED','PAID','PREPARING','READY','DISPATCHED','PICKED_UP','COMPLETED','CANCELLED') "
                   "AND order_type IN ('DINE_IN','PICKUP','DELIVERY')",
    "order_lines": "line_id IS NOT NULL AND order_id IS NOT NULL "
                   "AND CAST(quantity AS BIGINT) > 0 AND CAST(base_price AS DECIMAL(14,2)) >= 0",
    "order_reviews": "review_id IS NOT NULL AND order_id IS NOT NULL AND CAST(rating AS INT) BETWEEN 0 AND 5",
    "inventory_movements": "movement_id IS NOT NULL AND movement_type IN ('RECEIPT','USAGE','WASTE','ADJUSTMENT') "
                           "AND CAST(quantity AS DECIMAL(20,4)) != 0",
    # ...
}
```

### 2.7 Dead Letter Queue (DLQ)

Невалидные записи попадают в `s3a://bronze/dlq/{table_name}/` с дополнительной колонкой `dlq_reason`:

```python
dlq_df = (validated_df
          .filter(~col("_valid"))
          .withColumn("dlq_reason", lit(f"Failed rule: {rule}"))
          .select(*output_cols, "dlq_reason"))
dlq_df.write.mode("append").parquet(dlq_path)
```

### 2.8 Партиционирование Bronze (Partitioning)

Bronze записывает данные с партиционированием по дате события (`partition_date`). Это позволяет:
- **Ускорить чтение в Silver** — фильтрация по дате без полного сканирования
- **Оптимизировать хранение** — иерархическая структура `partition_date=YYYY-MM-DD/`
- **Поддержать инкрементальную загрузку** — Silver читает только нужные партиции

```python
# В process_microbatch() перед записью валидных данных:
valid_df = valid_df.withColumn(
    "partition_date",
    to_date(col("event_ts"))
)
valid_df.write \
    .mode("append") \
    .partitionBy("partition_date") \
    .parquet(bronze_path)
```

**Структура директорий после записи:**

```
s3a://bronze/cdc/orders/
  partition_date=2026-06-15/
    part-00000-xxx.snappy.parquet
  partition_date=2026-06-16/
    part-00000-yyy.snappy.parquet
```

**Примечания:**
- DLQ-записи записываются **без** партиционирования (нет колонки `partition_date`)
- Партиционирование применяется только к валидным данным
- Колонка `partition_date` вычисляется из `event_ts` (Kafka timestamp) через `to_date()`
- Формат директорий — Hive-совместимый (`partition_date=YYYY-MM-DD`), что позволяет Spark автоматически отфильтровывать ненужные партиции при чтении

### 2.9 Graceful Shutdown

Двухуровневый механизм корректного завершения:

1. **Сигнальный обработчик** (SIGINT/SIGTERM) — останавливает активные стримы и Spark
2. **Блок `try/finally`** — гарантирует остановку даже при необработанных исключениях

```python
def signal_handler(sig, frame):
    print(f"[*] Received signal {sig}. Initiating graceful shutdown...")
    spark.streams.active and [q.stop() for q in spark.streams.active]
    spark.stop()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

try:
    # ... streaming/batch logic ...
finally:
    for q in spark.streams.active:
        q.stop()
    spark.stop()
```

### 2.10 Ключевые функции

| Функция | Назначение |
|---|---|
| `build_spark(batch_mode)` | Создание SparkSession с AQE и настройками |
| `topic_to_table_name(col_topic)` | Извлечение имени таблицы из Kafka topic |
| `table_schema_ddl(table_name)` | Получение DDL-схемы для парсинга JSON |
| `enrich_base_df(kafka_df)` | Обогащение сырого Kafka DataFrame метаданными |
| `process_microbatch(df, epoch_id)` | Основной callback для `foreachBatch` — парсинг, валидация, запись |

---

## 3. Silver Layer (`06_spark_silver.py`)

### 3.1 Назначение

Читает Parquet-файлы из Bronze-слоя, трансформирует и загружает в Iceberg-таблицы Hive Metastore. **Результат: 14 Iceberg-таблиц** в неймспейсе `hive.default`.

### 3.2 Архитектура

```
s3a://bronze/cdc/{table}/*.parquet
        │
        ▼
  read_bronze(spark, table)
        │  · parse value_json → typed columns
        │  · extract metadata (table_name, event_ts, kafka_key, etc.)
        ▼
  ┌─────────────────────────────────────────────┐
  │           Тип обработки таблицы              │
  ├───────────────┬──────────────┬──────────────┤
  │    SCD2       │    MERGE     │    APPEND    │
  │ (4 таблицы)   │ (4 таблицы)  │ (5 таблиц)   │
  └───────────────┴──────────────┴──────────────┘
        │               │               │
        ▼               ▼               ▼
  handle_scd2()   handle_merge()  handle_append()
        │               │               │
        ▼               ▼               ▼
  hive.default.   hive.default.   hive.default.
  dim_cafe        orders           dim_customer
  dim_employee    order_lines      dim_address
  dim_menu_item   order_reviews    dim_category
  dim_ingredient  inventory_mvmts  recipe_ingredients
                                   operation_events

  ┌────────────────────────────────────────────────┐
  │             CDC Changelog                      │
  │  handle_order_transitions()                    │
  │  hive.default.order_status_transitions (APPEND)│
  └────────────────────────────────────────────────┘
```

### 3.3 Категории таблиц

| Категория | Таблицы Bronze | Таблицы Iceberg | Логика |
|---|---|---|---|
| **SCD2** | cafes, employees, menu_items, ingredients | dim_cafe, dim_employee, dim_menu_item, dim_ingredient | Отслеживание истории изменений |
| **MERGE** | orders, order_lines, order_reviews, inventory_movements | orders, order_lines, order_reviews, inventory_movements | Upsert по natural key |
| **APPEND** | customers, customer_addresses, categories, recipe_ingredients, operation_events | dim_customer, dim_address, dim_category, recipe_ingredients, operation_events | Только новые записи (без update) |

### 3.4 SCD Type 2 (`handle_scd2`)

**Концепция:** Каждое изменение отслеживаемых атрибутов создаёт новую версию записи. Старая версия закрывается (`is_current = FALSE`, `valid_to = new.valid_from`).

**Отслеживаемые колонки (SCD2_COLS):**

| Таблица | Отслеживаемые атрибуты |
|---|---|
| cafes | name, city, address, status |
| employees | full_name, role, cafe_id, status, hire_date |
| menu_items | name, category_id, selling_price, is_active |
| ingredients | name, unit, default_cost_per_unit, default_shelf_life_days |

**Алгоритм SCD2:**

```
1. Чтение Bronze Parquet → парсинг value_json
2. Дедупликация: row_number() OVER (PARTITION BY natural_key ORDER BY event_ts DESC), rn=1
3. Вычисление хеша отслеживаемых колонок: SHA2(CONCAT(col1, col2, ...), 256)
4. JOIN с текущим состоянием (is_current = TRUE)
5. Определение изменений: новый NK ИЛИ хеш отличается
6. Закрытие старых версий: MERGE INTO — SET is_current=FALSE, valid_to=new.updated_at
7. Вставка новых версий: INSERT — valid_from=updated_at, valid_to=NULL, is_current=TRUE
8. Safety dedup: устранение дубликатов is_current=true (если close-MERGE не сработал)
```

**Структура SCD2-таблицы:**

```
┌──────────┬───────────┬─────────┬───────────────┬──────────────┐
│ cafe_id  │   name    │ status  │  valid_from   │   valid_to   │ is_current │
├──────────┼───────────┼─────────┼───────────────┼──────────────┤
│    1     │ Cafe A    │ OPEN    │ 2024-01-01    │ 2024-06-15   │ FALSE      │
│    1     │ Cafe A+   │ RENOV.  │ 2024-06-15    │ NULL         │ TRUE       │
│    2     │ Cafe B    │ OPEN    │ 2024-03-01    │ NULL         │ TRUE       │
└──────────┴───────────┴─────────┴───────────────┴──────────────┘
```

**Правила SCD2:**
- `valid_from` = `updated_at` источника (бизнес-время), приведённое к `TimestampType`
- `valid_to` новой версии = `NULL`
- `is_current` = `TRUE` только для последней версии
- `valid_to` закрытой версии = `valid_from` новой версии
- Хеш вычисляется как `SHA2(coalesce(col, 'NULL')::string || ...)`, 256 бит

**Защита от дубликатов (Safety Dedup):** После основного MERGE выполняется проверка: если у одного NK оказалось больше одной строки с `is_current = TRUE`, оставляется версия с максимальным `valid_from`, остальные закрываются (`is_current = FALSE`, `valid_to = CURRENT_TIMESTAMP()`).

### 3.5 MERGE-логика (`handle_merge`)

**Применяется к:** orders, order_lines, order_reviews, inventory_movements

**Алгоритм:**
```
1. Чтение Bronze Parquet
2. Дедупликация по NK (keep latest by event_ts)
3. Если таблица не существует → create (writeTo)
4. Если существует → MERGE INTO:
   - MATCHED (по natural key) → UPDATE все колонки кроме NK
   - NOT MATCHED → INSERT всю строку
```

```sql
MERGE INTO hive.default.orders t
USING _merge_src s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET
  t.cafe_id = s.cafe_id,
  t.status = s.status,
  ...
WHEN NOT MATCHED THEN INSERT *
```

### 3.6 APPEND-логика (`handle_append`)

**Применяется к:** customers, customer_addresses, categories, recipe_ingredients, operation_events

**Алгоритм:**
```
1. Чтение Bronze Parquet
2. Дедупликация по NK (keep latest by event_ts)
3. Если таблица не существует → create
4. Если существует → LEFT ANTI JOIN с целевой таблицей по NK
   (пишем только те строки, чей NK ещё не существует в target)
```

Это предотвращает дублирование: если запись уже загружена, повторно она не добавляется.

```python
new_only = out.alias("s").join(
    target.select(*nk_cols_list).alias("t"),
    on=nk_cols_list,
    how="left_anti"
)
new_only.writeTo(fn).append()
```

### 3.7 order_status_transitions — CDC Changelog

**Назначение:** Сохраняет **полную историю изменений статусов заказов** из CDC-событий Bronze. В отличие от MERGE-таблицы `orders` (где хранится только последнее состояние), эта таблица фиксирует каждое изменение статуса как отдельную запись — один заказ может иметь несколько строк (по одной на каждый статус).

**Ключевые отличия от `orders` (MERGE)**:
| Свойство | `orders` (MERGE) | `order_status_transitions` (APPEND) |
|---|---|---|
| Количество строк на заказ | 1 (последнее состояние) | N (одна на каждый статус) |
| Источник Bronze | Только latest (row_number dedup) | **Все** CDC-события |
| Назначение | Текущее состояние фактов | Полный лайфсайкл заказа (`fact_order_lifecycle`) |

**Алгоритм:**

```
1. Читает ВСЕ CDC-события из Bronze → s3a://bronze/cdc/orders/
   (без дедупликации по NK — сохраняется каждое изменение)
2. Парсит value_json, извлекает order_id, status, event_time и т.д.
3. Фильтрует NULL (order_id IS NOT NULL, status IS NOT NULL, event_time IS NOT NULL)
4. Дедуплицирует точные повторы CDC на (order_id, status, event_time, kafka_key)
5. APPEND-вставка с LEFT ANTI JOIN по (order_id, status, event_time)
   — если запись с таким же ключом уже есть, не добавляется
```

```python
def handle_order_transitions(spark):
    """Читает ВСЕ CDC-события из Bronze orders → APPEND в Silver."""
    raw = spark.read.parquet("s3a://bronze/cdc/orders/")
    parsed = raw.withColumn("rec", from_json("value_json", ddl)) \
        .select(
            col("rec.order_id").cast("string").alias("order_id"),
            col("rec.status").cast("string").alias("status"),
            col("rec.updated_at").cast(TimestampType()).alias("event_time"),
            # ... cafe_id, customer_id, address_id, waiter_id, driver_id, order_type, created_at
        ).filter(
            col("order_id").isNotNull() & col("status").isNotNull() & col("event_time").isNotNull()
        )

    # Dedup exact CDC duplicates
    w = Window.partitionBy("order_id", "status", "event_time", "kafka_key") \
        .orderBy(col("event_ts").desc())
    deduped = parsed.withColumn("rn", row_number().over(w)).filter("rn=1")

    # LEFT ANTI JOIN for idempotency
    new_only = out.join(target.select("order_id","status","event_time"), ..., "left_anti")
    new_only.writeTo("hive.default.order_status_transitions").append()
```

**Структура таблицы:**

```sql
CREATE TABLE hive.default.order_status_transitions (
    order_id      STRING,
    cafe_id       BIGINT,
    customer_id   STRING,
    address_id    STRING,
    waiter_id     BIGINT,
    driver_id     BIGINT,
    order_type    STRING,
    status        STRING,        -- состояние заказа на данном шаге
    created_at    STRING,        -- время создания заказа
    event_time    TIMESTAMP      -- время изменения (время CDC-события)
);
```

**Вызов в `main()`:** После MERGE-таблиц, перед APPEND-таблицами — это гарантирует, что `order_status_transitions` получит все доступные CDC-события, включая те, которые ещё не дошли до итогового MERGE в `orders`.

**Объём данных:** ~227,664 строк (полная история по ~60 заказам с ~8 статусами каждый).

### 3.8 Natural Keys (Первичные ключи источников)

| Bronze таблица | Natural Key | Тип ключа |
|---|---|---|
| cafes | `cafe_id` | Одиночный |
| employees | `employee_id` | Одиночный |
| menu_items | `item_id` | Одиночный |
| ingredients | `ingredient_id` | Одиночный |
| customers | `customer_id` | Одиночный |
| customer_addresses | `address_id` | Одиночный |
| categories | `category_id` | Одиночный |
| recipe_ingredients | `item_id, ingredient_id` | **Составной** |
| orders | `order_id` | Одиночный |
| order_lines | `line_id` | Одиночный |
| order_reviews | `review_id` | Одиночный |
| inventory_movements | `movement_id` | Одиночный |
| operation_events | `event_id` | Одиночный |

### 3.9 Iceberg Maintenance

После обработки рекомендуется очистка снапшотов и orphan-файлов:

```sql
-- Оставить только последние 5 снапшотов
CALL hive.system.expire_snapshots('hive.default.orders', TIMESTAMP '2024-01-01', 5);

-- Удалить orphan-файлы старше 1 дня
CALL hive.system.remove_orphan_files('hive.default.orders');
```

### 3.10 Ключевые функции

| Функция | Назначение |
|---|---|
| `build_spark()` | Создание SparkSession с каталогом Iceberg, Hive Metastore и MinIO S3A |
| `read_bronze(spark, table)` | Чтение Bronze Parquet + парсинг value_json через from_json |
| `handle_scd2(spark, table)` | SCD Type 2: хеш-детект изменений → MERGE close → INSERT new |
| `handle_merge(spark, table)` | MERGE INTO: upsert фактов по natural key |
| `handle_append(spark, table)` | APPEND: только новые записи, anti-join с target |
| `handle_order_transitions(spark)` | CDC Changelog: все изменения статусов заказов → APPEND |
| `nk_columns(table)` | Разбор NK: одиночный или составной (`item_id,ingredient_id`) |
| `data_columns(df, table)` | Колонки для целевой таблицы (исключая метаданные, NK, updated_at) |

---

## 4. Качество данных (Data Quality)

### 4.1 Обработка NULL

- **Bronze:** `try_cast` используется для безопасного приведения типов в validation rules (например, `CAST(quantity AS BIGINT)` — невалидные значения попадают в DLQ, а не ломают пайплайн)
- **Silver:** `coalesce(col.cast("string"), lit("NULL"))` при вычислении SCD2-хеша — NULL заменяется строкой `"NULL"` для стабильности хеширования
- **Parse failures:** Если `from_json` возвращает `NULL`-struct (неудачный парсинг), запись помечается как `_valid = FALSE` и отправляется в DLQ

### 4.2 Дедупликация

| Слой | Метод |
|---|---|
| Bronze | Нет дедупликации — все сырые сообщения сохраняются (включая повторы Kafka) |
| Silver SCD2 | `row_number() OVER (PARTITION BY nk ORDER BY event_ts DESC)`, `rn = 1` |
| Silver MERGE | `row_number() OVER (PARTITION BY nk ORDER BY event_ts DESC)`, `rn = 1` |
| Silver APPEND | Source-side dedup + target-side `LEFT ANTI JOIN` |

### 4.3 Валидация (Bronze)

Bronze проверяет 13 таблиц перед записью:
- **NOT NULL** на ключевых полях (id, name)
- **IN-предикаты** для enum-полей (`status`, `order_type`, `movement_type`)
- **Диапазонные проверки:** rating 0–5, quantity > 0, base_price ≥ 0, quantity ≠ 0

Невалидные записи пишутся в DLQ с указанием причины.

### 4.4 Schema Evolution

- Bronze: жёсткие схемы (`CDC_SCHEMAS`, `DIRECT_EVENT_SCHEMAS`) — новые поля игнорируются, отсутствующие становятся NULL
- Silver: Iceberg schema-on-write — при первом создании таблицы фиксируется схема; Iceberg v2 поддерживает `ALTER TABLE ... ADD COLUMN`

---

## 5. Конфигурация

### 5.1 spark-defaults.conf

```properties
# Iceberg catalog
spark.sql.extensions                     org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.hive                   org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.hive.type              hive
spark.sql.catalog.hive.uri              thrift://hive-metastore:9083
spark.sql.catalog.hive.warehouse        s3a://silver/iceberg-warehouse/

# MinIO S3A
spark.hadoop.fs.s3a.impl               org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint           http://minio:9000
spark.hadoop.fs.s3a.access.key         minioadmin
spark.hadoop.fs.s3a.secret.key         minioadmin
spark.hadoop.fs.s3a.path.style.access  true
spark.hadoop.fs.s3a.connection.ssl.enabled  false

# Kafka
spark.sql.streaming.kafka.maxOffsetsPerTrigger  50000

# Tuning
spark.sql.adaptive.enabled              true
spark.sql.adaptive.coalescePartitions.enabled  true
spark.sql.adaptive.skewJoin.enabled     true
spark.sql.shuffle.partitions            16
spark.dynamicAllocation.enabled         false
```

### 5.2 Память и ресурсы

| Настройка | Значение |
|---|---|
| Spark Master | 1 master (standalone) |
| Spark Worker | 1 worker, 2 cores, 2G memory |
| Bronze driver memory | По умолчанию (1g) |
| Silver driver memory | Рекомендуется `--driver-memory 4g` |

### 5.3 Volume Mount (docker-compose.yml)

Скрипты Spark монтируются в контейнеры через volume-маппинг (`:ro` — read-only). Это позволяет редактировать скрипты на хосте без пересборки Docker-образа и без копирования файлов внутрь контейнера.

```yaml
# docker-compose.yml — фрагмент для spark-master и spark-worker
volumes:
  - ./spark/conf/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro
  - ./05_spark_bronze.py:/opt/spark/work-dir/05_spark_bronze.py:ro
  - ./06_spark_silver.py:/opt/spark/work-dir/06_spark_silver.py:ro
```

**Маппинг путей:**

| Путь на хосте | Путь в контейнере | Назначение |
|---|---|---|
| `./05_spark_bronze.py` | `/opt/spark/work-dir/05_spark_bronze.py` | Bronze-скрипт |
| `./06_spark_silver.py` | `/opt/spark/work-dir/06_spark_silver.py` | Silver-скрипт |
| `./spark/conf/spark-defaults.conf` | `/opt/spark/conf/spark-defaults.conf` | Конфигурация Spark |

**Примечания:**
- Флаг `:ro` (read-only) предотвращает случайное изменение скриптов изнутри контейнера
- Изменения на хосте применяются мгновенно — не требуется перезапуск контейнера
- Оба контейнера (`spark-master` и `spark-worker`) получают одинаковые volume mount'ы
- Скрипты запускаются через `spark-submit /opt/spark/work-dir/05_spark_bronze.py`

### 5.4 Docker-образ

Основан на `apache/spark:3.5.1` с дополнительными JAR:

| JAR | Назначение |
|---|---|
| `iceberg-spark-runtime-3.5_2.12-1.8.1.jar` | Iceberg + Spark интеграция |
| `hadoop-aws-3.3.4.jar` | S3A filesystem |
| `aws-java-sdk-bundle-1.12.367.jar` | AWS SDK (требуется hadoop-aws) |
| `spark-sql-kafka-0-10_2.12-3.5.1.jar` | Kafka Structured Streaming |
| `kafka-clients-3.5.1.jar` | Kafka client |
| `spark-streaming-kafka-0-10_2.12-3.5.1.jar` | Kafka streaming source |
| `spark-token-provider-kafka-0-10_2.12-3.5.1.jar` | Kafka token provider |
| `commons-pool2-2.12.0.jar` | Connection pooling |

### 5.5 Проверка состояния

| Ресурс | Путь | Очистка |
|---|---|---|
| Bronze checkpoint | `s3a://spark-checkpoints/bronze/` | `mc rm --recursive local/spark-checkpoints/bronze/` |
| Bronze data | `s3a://bronze/cdc/{table}/` | `mc rm --recursive local/bronze/cdc/{table}/` |
| Bronze DLQ | `s3a://bronze/dlq/{table}/` | `mc rm --recursive local/bronze/dlq/{table}/` |
| Silver warehouse | `s3a://silver/iceberg-warehouse/` | `mc rm --recursive local/silver/` |
| Hive Metastore | PostgreSQL (thrift://hive-metastore:9083) | `DROP TABLE hive.default.{table}` |

---

## 6. Производительность (Performance)

### 6.1 Ожидаемое время выполнения

| Операция | Время | Примечание |
|---|---|---|
| Bronze (batch, 16 топиков) | ~400 сек | 50K offsets per trigger, 234,690 строк, с партиционированием |
| Silver (single pass) | ~31 сек | 14 таблиц, включая order_status_transitions |

### 6.2 Количество строк по таблицам (ориентировочно)

| Iceberg-таблица | Категория | ~Строк |
|---|---|---|
| dim_cafe | SCD2 | 8 |
| dim_employee | SCD2 | 50 |
| dim_menu_item | SCD2 | 25 |
| dim_ingredient | SCD2 | 12 |
| dim_customer | APPEND | 45 |
| dim_address | APPEND | 45 |
| dim_category | APPEND | 8 |
| recipe_ingredients | APPEND | 35 |
| operation_events | APPEND | 10 |
| orders | MERGE | 60 |
| order_lines | MERGE | 120 |
| order_reviews | MERGE | 50 |
| inventory_movements | MERGE | 200 |
| order_status_transitions | APPEND (changelog) | 227,664 |

### 6.3 Оптимизации

| Оптимизация | Где | Эффект |
|---|---|---|
| AQE (Adaptive Query Execution) | Оба | Авто-коалесцирование партиций, skew join |
| `shuffle.partitions = 8` (Silver) | Silver | Оптимальное число shuffle-партиций для малых данных (увеличено с 2; 2 создавало слишком мало параллелизма) |
| `persist()` перед `.count()` в handle_scd2 | Silver | Кэширование DataFrame перед вызовом `.count()` предотвращает повторное вычисление (двойной проход) |
| `partitionBy("partition_date")` (Bronze) | Bronze | Hive-партиционирование ускоряет чтение в Silver, поддерживает инкрементальную загрузку |
| `dynamic.partitionOverwriteMode` | Bronze | Атомарная перезапись партиций |
| `maxOffsetsPerTrigger = 50000` | Bronze | Контроль размера ��икро-батча |
| `LEFT ANTI JOIN` (APPEND) | Silver | Эффективное исключение существующих записей |
| `distinct().collect()` по table_name | Bronze | Избегаем полного сканирования на каждую таблицу |
| `row_number()` дедупликация | Silver | Детерминированный выбор последней версии |
| `spark.sparkContext.setLogLevel("ERROR")` | Bronze | Подавление KAFKA-1894 и других предупреждений (сотни/тысячи сообщений на микро-батч) |

### 6.4 Bottlenecks

- **S3A latency:** MinIO внутри Docker — ~10-20ms на запрос; при большом количестве мелких файлов может замедлять запись
- **SCD2 MERGE:** Два последовательных MERGE (close old + insert new) — не атомарно, но допустимо для batch-режима
- **Kafka overhead:** 50K сообщений за trigger — нормально для девелоперского окружения, требует настройки для продакшена

---

## 7. Диагностика и устранение неполадок (Troubleshooting)

### 7.1 Stale Checkpoint (зависшее состояние)

**Симптом:** Bronze повторно не читает новые сообщения; Silver не видит изменения.

**Причина:** Checkpoint сохранил offset, но данные были удалены/пересозданы.

**Решение:**
```bash
# Очистить Bronze checkpoint
docker exec spark-master mc rm --recursive local/spark-checkpoints/bronze/

# Очистить конкретную таблицу Bronze
docker exec spark-master mc rm --recursive local/bronze/cdc/orders/
docker exec spark-master mc rm --recursive local/bronze/cdc/order_lines/
# ... (повторить для всех нужных таблиц)
```

### 7.2 S3AFileSystem Errors

**Симптом:**
```
java.lang.NoSuchMethodError: com.amazonaws.services.s3.AmazonS3ClientBuilder
```

**Причина:** Несовпадение версий `hadoop-aws` и `aws-java-sdk-bundle`.

**Решение:** Убедиться, что версии совпадают:
- `hadoop-aws` = 3.3.4 (соответствует Hadoop 3.3.4 в apache/spark:3.5.1)
- `aws-java-sdk-bundle` = 1.12.367

### 7.3 KAFKA-1894 Warnings

**Симптом:** Логи забиты предупреждениями:
```
WARN KafkaDataConsumer: KAFKA-1894: ... 
```

**Причина:** Spark Structured Streaming логирует внутренние ребалансировки Kafka consumer.

**Решение (применено):**
```python
spark.sparkContext.setLogLevel("ERROR")  # в 05_spark_bronze.py
```
Подавляет все предупреждения уровня WARN и ниже. В production оставить WARN.

### 7.4 Bronze не завершается (hanging)

**Симптом:** Процесс висит после завершения обработки, не выходит.

**Причина:** Spark Structured Streaming не завершает активные стримы / SparkContext.

**Решение (применено):**
- Graceful shutdown через `try/finally` — гарантирует вызов `spark.streams.active.stop()` и `spark.stop()`
- Сигнальный обработчик SIGINT/SIGTERM

### 7.5 Silver: таблица не видна в Hive Metastore

**Симптом:** `SHOW TABLES IN hive.default` не показывает таблицу, но файлы в S3 есть.

**Решение:**
```bash
# Проверить Hive Metastore
docker exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.hive.uri=thrift://hive-metastore:9083 \
  -e "SHOW TABLES IN hive.default;"

# Проверить PostgreSQL метаданные
docker exec hive-metastore-db psql -U hiveuser -d metastore \
  -c "SELECT TBL_NAME FROM TBLS;"
```

### 7.6 Очистка и сброс (Full Reset)

Полный сброс всего пайплайна:

```bash
# 1. Очистить Bronze
docker exec spark-master mc rm --recursive local/bronze/
docker exec spark-master mc rm --recursive local/spark-checkpoints/bronze/

# 2. Очистить Silver
docker exec spark-master mc rm --recursive local/silver/

# 3. Очистить Hive Metastore (через Spark SQL)
docker exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.hive.uri=thrift://hive-metastore:9083 \
  -e "
    DROP TABLE IF EXISTS hive.default.dim_cafe;
    DROP TABLE IF EXISTS hive.default.dim_employee;
    -- ... (повторить для всех 13 таблиц)
  "

# 4. Перезапустить Bronze и Silver
```

### 7.7 Common Issues Matrix

| Проблема | Причина | Решение |
|---|---|---|
| Bronze не читает новые данные | Stale checkpoint | Очистить `s3a://spark-checkpoints/bronze/` |
| Silver: `AnalysisException: table not found` | Hive Metastore не запущен | Проверить `docker ps \| grep hive-metastore` |
| SCD2: дубликаты is_current=true | MERGE close не сработал (snapshot isolation) | Safety dedup срабатывает автоматически |
| Медленная запись Parquet | Много мелких файлов | Увеличить `maxOffsetsPerTrigger` или coalesce |
| Out of Memory (OOM) | Мало памяти на driver | Добавить `--driver-memory 4g` для Silver |
| `NoSuchMethodError` при S3A | Несовпадение версий JAR | Проверить hadoop-aws ↔ aws-java-sdk версии |

---

## 8. Примеры использования (Usage Examples)

### 8.1 Запуск Bronze

```bash
# Batch mode (обработать всё доступное и выйти)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  /opt/spark/work-dir/05_spark_bronze.py \
  --batch

# Streaming mode (непрерывная обработка, каждые 10 сек)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  /opt/spark/work-dir/05_spark_bronze.py
```

### 8.2 Запуск Silver

```bash
# Batch mode (single pass по всем таблицам)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  --driver-memory 4g \
  /opt/spark/work-dir/06_spark_silver.py \
  --batch
```

### 8.3 Просмотр данных

```bash
# Просмотр списка Iceberg-таблиц
docker exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.hive.uri=thrift://hive-metastore:9083 \
  -e "SHOW TABLES IN hive.default;"

# Просмотр содержимого таблицы
docker exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.hive.uri=thrift://hive-metastore:9083 \
  -e "SELECT * FROM hive.default.dim_cafe;"

# Проверка SCD2 (только текущие версии)
docker exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.hive.uri=thrift://hive-metastore:9083 \
  -e "SELECT * FROM hive.default.dim_cafe WHERE is_current = TRUE;"
```

### 8.4 Проверка Bronze (Parquet)

```bash
# Список директорий Bronze
docker exec spark-master mc ls local/bronze/cdc/

# Проверка количества файлов в таблице
docker exec spark-master mc ls local/bronze/cdc/orders/ | wc -l

# Проверка DLQ
docker exec spark-master mc ls local/bronze/dlq/
```

### 8.5 Полный цикл (End-to-End)

```bash
# 1. Bronze — загрузить все CDC-события
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  /opt/spark/work-dir/05_spark_bronze.py --batch

# 2. Silver — трансформировать в Iceberg
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  --driver-memory 4g \
  /opt/spark/work-dir/06_spark_silver.py --batch

# 3. Gold — dbt трансформации
cd dbt_project && dbt run
```

### 8.6 Spark Web UI

```bash
# Spark Master UI
http://localhost:8080

# Spark Worker UI
http://localhost:8081
```

---

## 9. Структура Iceberg-таблиц (Schema Reference)

### 9.1 SCD2 Dimensions

```sql
-- dim_cafe
CREATE TABLE hive.default.dim_cafe (
  cafe_id      BIGINT,
  name         STRING,
  city         STRING,
  address      STRING,
  status       STRING,
  valid_from   TIMESTAMP,
  valid_to     TIMESTAMP,
  is_current   BOOLEAN
);

-- dim_employee
CREATE TABLE hive.default.dim_employee (
  employee_id  BIGINT,
  full_name    STRING,
  role         STRING,
  cafe_id      BIGINT,
  status       STRING,
  hire_date    STRING,
  valid_from   TIMESTAMP,
  valid_to     TIMESTAMP,
  is_current   BOOLEAN
);

-- dim_menu_item
CREATE TABLE hive.default.dim_menu_item (
  item_id       BIGINT,
  name          STRING,
  category_id   BIGINT,
  selling_price STRING,
  is_active     STRING,
  valid_from    TIMESTAMP,
  valid_to      TIMESTAMP,
  is_current    BOOLEAN
);

-- dim_ingredient
CREATE TABLE hive.default.dim_ingredient (
  ingredient_id           BIGINT,
  name                    STRING,
  unit                    STRING,
  default_cost_per_unit   STRING,
  default_shelf_life_days STRING,
  valid_from              TIMESTAMP,
  valid_to                TIMESTAMP,
  is_current              BOOLEAN
);
```

### 9.2 Append Dimensions (без SCD2)

```sql
-- dim_customer, dim_address, dim_category, recipe_ingredients, operation_events
-- (без valid_from/valid_to/is_current — только бизнес-колонки)
```

### 9.3 Facts (MERGE)

```sql
-- orders, order_lines, order_reviews, inventory_movements
-- (бизнес-колонки из источника, без SCD2-метаданных)
```

---

## 10. Принципиальные решения (Design Decisions)

| Решение | Обоснование |
|---|---|
| Bronze: `failOnDataLoss = false` | Данные в dev-окружении не критичны; избегаем аварийных остановов при сбросе топиков |
| Bronze: DLQ вместо отбрасывания | Возможность аудита невалидных записей; отладка схемы |
| Bronze: `partitionBy("partition_date")` | Ускорение чтения в Silver через фильтрацию по дате; поддержка инкрементальной загрузки |
| Silver: `order_status_transitions` отдельной таблицей | Сохранение полного лайфсайкла заказов без дублирования в MERGE-таблице `orders` |
| Silver: `updated_at` как `valid_from` | Используется бизнес-время, а не время обработки (Ingestion Time) |
| Silver: Safety dedup после SCD2 MERGE | Защита от неатомарности close+insert при Iceberg snapshot isolation |
| Silver: `LEFT ANTI JOIN` для APPEND | Эффективнее, чем MERGE с проверкой всех колонок; NK-уровень достаточен |
| Silver: `persist()` перед `.count()` в SCD2 | Предотвращает двойное вычисление DataFrame; сокращает время SCD2-обработки |
| Silver: `shuffle.partitions = 8` | Оптимальный баланс между параллелизмом и overhead для малых данных |
| Bronze: `spark.sparkContext.setLogLevel("ERROR")` | Подавление KAFKA-1894 — тысячи предупреждений на каждый микро-батч |
| Spark standalone (не Kubernetes) | Минимальный DevOps-оверхед для локальной разработки |
| Iceberg v2 (format-version 2) | Поддержка MERGE INTO, row-level deletes |
| Volume mount для Spark-скриптов | Мгновенное применение изменений без пересборки образа; `:ro` для безопасности |

---

## 11. Быстрый старт (Quick Start)

```bash
# 1. Запустить инфраструктуру
docker compose up -d

# 2. Дождаться готовности сервисов (~30 сек)
docker ps | grep -E "redpanda|minio|spark-master|hive-metastore|postgres"

# 3. Запустить Bronze
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  /opt/spark/work-dir/05_spark_bronze.py --batch

# 4. Запустить Silver
docker exec spark-master /opt/spark/bin/spark-submit \
  --master local[1] \
  --driver-memory 4g \
  /opt/spark/work-dir/06_spark_silver.py --batch

# 5. Проверить результат
docker exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.hive.uri=thrift://hive-metastore:9083 \
  -e "SHOW TABLES IN hive.default;"
```

Ожидаемый результат: 14 таблиц в `hive.default` (включая `order_status_transitions`).
