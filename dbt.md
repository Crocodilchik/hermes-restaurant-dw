# dbt Project Documentation — Restaurant Analytics DWH

## 1. Обзор (Overview)

**dbt (data build tool)** — ядро трансформационного слоя (Gold Layer) в архитектуре
Restaurant Analytics Data Warehouse. dbt выполняет преобразование сырых данных из
Silver-слоя (Apache Iceberg на MinIO/S3) в аналитические модели Gold-слоя (DuckDB),
реализуя методологию Кимбалла (звёздная схема с измерениями и фактами) и Slowly
Changing Dimensions Type 2 (SCD2).

### 1.1. Технологический стек

| Компонент | Технология | Назначение |
|-----------|-----------|------------|
| **Database** | DuckDB | In-process аналитическая БД (OLAP) |
| **Storage** | MinIO (S3-compatible) | Хранилище Silver-слоя (Iceberg Parquet) |
| **Extensions** | `httpfs` | Чтение Parquet из S3 напрямую DuckDB |
| **Orchestration** | dbt CLI | Трансформации T в ELT-пайплайне |

### 1.2. Поток данных (Data Flow)

```
Bronze (CDC/Kafka) → Spark Structured Streaming → Silver (Iceberg/S3)
                                                          ↓
                                              dbt (DuckDB + httpfs)
                                                   ↙         ↘
                                          staging views    dimensions/facts/kpi
                                                   ↘         ↙
                                              Gold (analytics.duckdb)
```

1. **Bronze**: сырые CDC-события из Redpanda/Kafka в формате Parquet (`s3://bronze/cdc/orders/*.parquet`)
2. **Silver**: очищенные данные в Apache Iceberg-формате (`s3://silver/iceberg-warehouse/...`), записанные Spark Structured Streaming
3. **Gold**: аналитические витрины в DuckDB (`target/analytics.duckdb`), построенные dbt

### 1.3. Ключевые архитектурные решения

- **Point-in-Time (PIT) joins**: факты присоединяются к SCD2-измерениям с временной логикой
  `valid_from <= event_time AND (valid_to IS NULL OR valid_to > event_time)`
- **Dual-resolution strategy**: при отсутствии совпадения по PIT используется fallback на текущую
  версию (`is_current = true`)
- **Surrogate Keys**: MD5-хэш от натурального ключа + `valid_from` → UBIGINT
- **Incremental loading**: факты и KPI используют `is_incremental()` для CDC-паттерна

---

## 2. Структура проекта (Project Structure)

```
dbt_project/
├── dbt_project.yml          # Конфигурация проекта
├── profiles.yml             # Подключение к DuckDB + S3
├── models/
│   ├── stage/               # 14 staging-моделей (view)
│   ├── dim/                 # 7 dimension-моделей (table)
│   ├── fact/                # 6 fact-моделей (incremental)
│   ├── kpi/                 # 6 KPI-моделей (table)
│   └── schema.yml           # Декларативные тесты (198 tests)
├── tests/                   # 21 data-тест (SQL-based)
│   └── generic/             # 1 generic-тест (unique_current_per_nk)
├── macros/                  # 5 переиспользуемых макросов
├── target/                  # Артефакты сборки + analytics.duckdb
└── logs/                    # Логи dbt
```

### 2.1. Стратегия материализации

| Слой | materialized | Причина |
|------|-------------|---------|
| `stage` | **view** | Всегда актуальны, читают напрямую из S3 Iceberg |
| `dim` | **table** | Полный пересчёт SCD2 при каждом `dbt run` |
| `fact` | **incremental** | Добавление новых строк по `unique_key` (CDC-style) |
| `kpi` | **table** | Полный пересчёт агрегатов; зависит от фактов |

### 2.2. Конфигурация подключения (profiles.yml)

```yaml
restaurant_analytics:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "target/analytics.duckdb"
      extensions:
        - httpfs           # чтение Parquet из S3
      settings:
        s3_endpoint: "localhost:9000"
        s3_access_key_id: "minioadmin"
        s3_secret_access_key: "minioadmin"
        s3_use_ssl: "false"
        s3_url_style: "path"
        s3_region: "us-east-1"
        http_timeout: 1200
        http_retries: 10
```

### 2.3. Граф зависимостей моделей (Mermaid)

```mermaid
graph TD
    subgraph "Silver (Iceberg/S3)"
        SILVER["dim_cafe, orders, order_lines, ..."]
    end

    subgraph "Staging (14 views)"
        STG_C["stg_cafes"]; STG_E["stg_employees"]
        STG_M["stg_menu_items"]; STG_I["stg_ingredients"]
        STG_CU["stg_customers"]; STG_A["stg_customer_addresses"]
        STG_CA["stg_categories"]; STG_RI["stg_recipe_ingredients"]
        STG_O["stg_orders"]; STG_OL["stg_order_lines"]
        STG_R["stg_order_reviews"]; STG_IM["stg_inventory_movements"]
        STG_OE["stg_operation_events"]
        STG_OAT["stg_orders_all_transitions"]
    end

    subgraph "Dimensions (7 tables)"
        D_DATE["dim_date"]; D_CAFE["dim_cafe"]
        D_CUST["dim_customer"]; D_EMP["dim_employee"]
        D_MENU["dim_menu_item"]; D_INGR["dim_ingredient"]
        D_ADDR["dim_address"]
    end

    subgraph "Facts (6 tables)"
        F_SALES["fact_sales"]; F_INV["fact_inventory_movements"]
        F_BAL["fact_inventory_balance"]; F_OPS["fact_operation_log"]
        F_LC["fact_order_lifecycle"]; F_REV["fact_reviews"]
    end

    subgraph "KPIs (6 tables)"
        KPI1["kpi_prep_time"]; KPI2["kpi_revenue_with_cogs"]
        KPI3["kpi_delay_deficit_correlation"]; KPI4["kpi_cancellation_funnel"]
        KPI5["kpi_spoilage_risk"]; KPI6["kpi_bottleneck_index"]
    end

    SILVER --> STG_C; SILVER --> STG_E; SILVER --> STG_M
    SILVER --> STG_I; SILVER --> STG_CU; SILVER --> STG_A
    SILVER --> STG_CA; SILVER --> STG_RI; SILVER --> STG_O
    SILVER --> STG_OL; SILVER --> STG_R; SILVER --> STG_IM
    SILVER --> STG_OE; SILVER --> STG_OAT

    STG_C --> D_CAFE; STG_E --> D_EMP; STG_M --> D_MENU
    STG_I --> D_INGR; STG_CU --> D_CUST; STG_A --> D_ADDR
    STG_CA --> D_MENU; D_CAFE --> D_EMP

    D_DATE --> F_SALES; D_CAFE --> F_SALES; D_MENU --> F_SALES
    D_CUST --> F_SALES; D_ADDR --> F_SALES; D_EMP --> F_SALES
    STG_OL --> F_SALES; STG_O --> F_SALES; STG_RI --> F_SALES
    D_INGR --> F_SALES; STG_M --> F_SALES

    D_DATE --> F_INV; D_CAFE --> F_INV; D_INGR --> F_INV; STG_IM --> F_INV
    D_DATE --> F_BAL; D_CAFE --> F_BAL; D_INGR --> F_BAL; STG_IM --> F_BAL
    D_DATE --> F_OPS; D_EMP --> F_OPS; STG_OE --> F_OPS
    D_DATE --> F_LC; D_CAFE --> F_LC; D_CUST --> F_LC; D_EMP --> F_LC; STG_OAT --> F_LC
    D_DATE --> F_REV; D_CAFE --> F_REV; D_CUST --> F_REV; D_EMP --> F_REV
    STG_R --> F_REV; STG_O --> F_REV

    F_LC --> KPI1; D_DATE --> KPI1; D_CAFE --> KPI1
    F_SALES --> KPI2; D_DATE --> KPI2; D_CAFE --> KPI2
    STG_IM --> KPI3; F_LC --> KPI3; D_CAFE --> KPI3; D_DATE --> KPI3
    STG_OAT --> KPI4; D_CAFE --> KPI4
    STG_IM --> KPI5; D_CAFE --> KPI5; D_INGR --> KPI5
    STG_M --> KPI5; STG_RI --> KPI5
    F_LC --> KPI6; D_DATE --> KPI6; D_CAFE --> KPI6
```

---

## 3. Staging Models (models/stage/) — 14 моделей

Staging-слой выполняет чтение, типизацию и дедупликацию данных из Silver Iceberg.
Все staging-модели материализованы как **view** и обновляются автоматически при каждом
запросе, поскольку читают Parquet напрямую из S3.

### 3.1. Ключевые техники

- **`{{ silver_source('table_name') }}`** — макрос для чтения Iceberg Parquet из S3:
  ```sql
  read_parquet('s3://silver/iceberg-warehouse/dim_cafe/**/*.parquet',
      HIVE_PARTITIONING=true)
  ```
- **`QUALIFY row_number()`** — дедупликация дубликатов из orphan-файлов Iceberg,
  которые ещё не были физически удалены garbage collector'ом MinIO
- **`try_cast()`** — безопасное приведение типов; при ошибке возвращает NULL
- **`coalesce()`** — fallback-значения для отсутствующих полей

### 3.2. Перечень staging-моделей

| Модель | Источник (Iceberg table) | Дедупликация | Особенности |
|--------|-------------------------|-------------|-------------|
| `stg_cafes` | `dim_cafe` | `cafe_id + valid_from` | SCD2; QUALIFY row_number |
| `stg_employees` | `dim_employee` | `employee_id + valid_from` | SCD2; hire_date как varchar |
| `stg_menu_items` | `dim_menu_item` | `item_id + valid_from` | SCD2; is_active как varchar |
| `stg_ingredients` | `dim_ingredient` | `ingredient_id + valid_from` | SCD2; cost_per_unit decimal(10,4) |
| `stg_customers` | `dim_customer` | — | valid_from = coalesce(created_at, current_timestamp) |
| `stg_customer_addresses` | `dim_address` | — | valid_from аналогично |
| `stg_categories` | `dim_category` | — | Простейшая: category_id + name |
| `stg_recipe_ingredients` | `recipe_ingredients` | — | item_id → ingredient_id → qty_per_unit |
| `stg_orders` | `orders` | `order_id` | timestamp-парсинг try_strptime(); event_time для SCD2 join |
| `stg_order_lines` | `order_lines` | `line_id` | final_price с fallback-расчётом: base * (1 - discount/100) |
| `stg_order_reviews` | `order_reviews` | `review_id` | rating как bigint |
| `stg_inventory_movements` | `inventory_movements` | `movement_id` | movement_type: RECEIPT/USAGE/WASTE/ADJUSTMENT |
| `stg_operation_events` | `operation_events` | `event_id` | entity_type: order/menu_item/ingredient |
| `stg_orders_all_transitions` | `order_status_transitions` (Silver APPEND) | `order_id + status + event_time` | Читает из Silver Iceberg (APPEND-only); upper(status); валидация статусов; дедупликация CDC |

### 3.3. Пример: stg_order_lines с fallback-расчётом final_price

```sql
select
    line_id::varchar as line_id,
    order_id::varchar as order_id,
    item_id::bigint as item_id,
    try_cast(base_price as decimal(10,2)) as base_price,
    try_cast(discount_pct as decimal(5,2)) as discount_pct,
    coalesce(
        try_cast(final_price as decimal(10,2)),
        round(
            try_cast(base_price as decimal(10,2))
            * (1.0 - coalesce(try_cast(discount_pct as decimal(5,2)), 0) / 100.0),
            2
        )
    ) as final_price,
    quantity::bigint as quantity,
    try_cast(created_at as timestamp) as event_time
from {{ silver_source('order_lines') }}
where line_id is not null
  and item_id is not null
  and item_id in (select item_id from {{ ref('stg_menu_items') }})
qualify row_number() over (partition by line_id order by event_time desc) = 1
```

### 3.4. stg_orders_all_transitions — особый случай

В отличие от большинства staging-моделей, читающих дименшен-таблицы Silver Iceberg,
эта модель читает **Silver таблицу `order_status_transitions`** — APPEND-only Iceberg-таблицу,
специально созданную Spark Structured Streaming (`06_spark_silver.py` → `handle_order_transitions()`).
В отличие от MERGE INTO (который хранит только последнее состояние), APPEND-only сохраняет
ВСЕ CDC-переходы статусов, что необходимо `fact_order_lifecycle` для построения
полного жизненного цикла заказа (CREATED → PAID → PREPARING → READY → DISPATCHED → COMPLETED).

```sql
-- Чтение из Silver Iceberg (APPEND-only таблица)
{{ silver_source('order_status_transitions') }}
-- Типизация полей
order_id::varchar as order_id,
cafe_id::bigint as cafe_id,
upper(status) as status,
-- Дедупликация точных дубликатов CDC (одинаковые order_id + status + event_time)
qualify row_number() over (
    partition by order_id, status, event_time
    order by event_time
) = 1
-- Валидация: только известные статусы
where status in (
    'CREATED', 'PAID', 'PREPARING', 'READY',
    'DISPATCHED', 'COMPLETED', 'CANCELLED'
)
```

---

## 4. Dimension Models (models/dim/) — 7 моделей

Измерения реализуют **SCD Type 2** (Slowly Changing Dimension) — отслеживание
исторических изменений через периоды действия (`valid_from`/`valid_to`) и
флаг текущей версии (`is_current`).

### 4.1. Паттерн SCD2

Измерения используют две стратегии в зависимости от источн��ка данных:

**Группа A (4 модели: dim_cafe, dim_employee, dim_menu_item, dim_ingredient):**
Silver-слой Spark Structured Streaming выполнил SCD2 (MERGE INTO) и записал
`valid_to`/`is_current` в Iceberg. Staging-модель транслирует их как есть,
dimension-модель не пересчитывает `valid_to`/`is_current` повторно.

**Группа B (2 модели: dim_customer, dim_address):**
Silver не выполняет SCD2 для этих таблиц (Structured Streaming не обрабатывает customer/address CDC).
Staging передаёт только `valid_from`; dimension-модель вычисляет `valid_to` через `LEAD(valid_from)`
и `is_current = LEAD(...) IS NULL`.

Все модели используют макрос `{{ surrogate_key(nk, valid_from) }}` для генерации SK.
Каждая staging-модель содержит `QUALIFY row_number()` для дедупликации orphan-файлов Iceberg
(файлов, которые ещё не были физически удалены garbage collector'ом MinIO) —
это data-quality guard, а не SCD2-логика.

```sql
-- Группа A: dim_cafe — valid_to/is_current напрямую из Silver SCD2
select
    {{ surrogate_key('cafe_id', 'valid_from') }} as cafe_sk,
    cafe_id, name, city, address, status,
    valid_from, valid_to, is_current
from {{ ref('stg_cafes') }}
```

```sql
-- Группа B: dim_customer — вычисление valid_to/is_current через LEAD
select
    {{ surrogate_key('customer_id', 'valid_from') }} as cust_sk,
    customer_id, name, email, loyalty_tier,
    valid_from,
    lead(valid_from) over (
        partition by customer_id order by valid_from
    ) as valid_to,
    (lead(valid_from) over (
        partition by customer_id order by valid_from
    ) is null) as is_current
from {{ ref('stg_customers') }}
```

### 4.2. Перечень dimension-моделей

| Модель | NK (натуральный ключ) | Surrogate Key | Особенности |
|--------|----------------------|---------------|-------------|
| `dim_date` | `formal_date` | `date_sk` | Календарь 2020-01-01 → 2035-12-31; флаги is_weekend, is_holiday (праздники РФ) |
| `dim_cafe` | `cafe_id` | `cafe_sk` | SCD2 Группа A; поля: name, city, address, status |
| `dim_customer` | `customer_id` | `cust_sk` | SCD2 Группа B (LEAD); поля: name, email, loyalty_tier |
| `dim_employee` | `employee_id` | `emp_sk` | SCD2 Группа A + PIT-join к dim_cafe для cafe_sk |
| `dim_menu_item` | `item_id` | `item_sk` | SCD2 Группа A; JOIN к stg_categories; cost_price чере�� recipe explosion с PIT ingredient costing |
| `dim_ingredient` | `ingredient_id` | `ingredient_sk` | SCD2 Группа A; поля: name, unit, default_cost_per_unit, default_shelf_life_days |
| `dim_address` | `address_id` | `address_sk` | SCD2 Группа B (LEAD); поля: address_text |

### 4.3. Surrogate Key (макрос)

Генерация детерминированного surrogate key из натурального ключа и `valid_from`:

```sql
{% macro surrogate_key(nk, valid_from) %}
    cast('0x' || substr(md5(concat(
        cast({{ nk }} as varchar),
        '_',
        cast({{ valid_from }} as varchar)
    )), 1, 15) as ubigint)
{% endmacro %}
```

Формула: `CAST('0x' || SUBSTR(MD5(nk || '_' || valid_from), 1, 15) AS UBIGINT)`

### 4.4. dim_employee — PIT-join к dim_cafe

Уникальный случай: dim_employee резолвит `cafe_sk` через Point-in-Time join к dim_cafe:

```sql
with emp_base as (
    select
        s.employee_id, s.full_name, s.role, s.cafe_id,
        s.hire_date, s.valid_from,
        dc.cafe_sk
    from {{ ref('stg_employees') }} s
    left join {{ ref('dim_cafe') }} dc
        on s.cafe_id = dc.cafe_id
        and dc.valid_from <= s.valid_from
        and (dc.valid_to is null or dc.valid_to > s.valid_from)
)
select
    {{ surrogate_key('employee_id', 'valid_from') }} as emp_sk,
    employee_id, full_name, role, cafe_sk, hire_date,
    valid_from,
    lead(valid_from) over (...) as valid_to,
    ...
from emp_base
```

### 4.5. dim_date — календарное измерение

```sql
-- Генерация через generate_series: фиксированный диапазон 2020-01-01 → 2035-12-31 (5,844 дня)
select unnest(generate_series(
    date '2020-01-01',
    date '2035-12-31',
    interval '1 day'
)) as d

-- Праздники РФ (Новый год, 23 февраля, 8 марта, 1 и 9 мая, 12 июня, 4 ноября)
case when (extract(month from d) = 1 and extract(day from d) <= 7)
      or (extract(month from d) = 2 and extract(day from d) = 23)
      -- ... остальные праздники
then true else false end as is_holiday
```

**Примечание**: диапазон расширен до 2035-12-31 (ранее был `current_date + interval '1 year'`)
для покрытия тестовых данных с датами в 2031 году (FUTURE_TIMESTAMP error injection).

---

## 5. Fact Models (models/fact/) — 6 моделей

Факты хранят транзакционные и событийные данные. Все факты материализованы как
**incremental** с `unique_key` — при повторном запуске добавляются только новые строки.

### 5.1. Паттерн Point-in-Time Join (PIT)

Факты присоединяются к SCD2-измерениям с двумя JOIN'ами:

1. **PIT-join** (`_pit`): `dc.valid_from <= event_time AND (dc.valid_to IS NULL OR dc.valid_to > event_time)` — исторически точное измерение на момент события
2. **Current fallback** (`_cur`): `dc.is_current AND dc_pit.sk IS NULL` — если историческая версия не найдена, берём текущую

```sql
left join {{ ref('dim_cafe') }} dc_pit
    on dc_pit.cafe_id = ol.cafe_id
    and dc_pit.valid_from <= ol.event_time
    and (dc_pit.valid_to is null or dc_pit.valid_to > ol.event_time)
left join {{ ref('dim_cafe') }} dc_cur
    on dc_cur.cafe_id = ol.cafe_id
    and dc_cur.is_current
    and dc_pit.cafe_sk is null
-- Использование:
coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk) as cafe_sk
```

### 5.2. Перечень fact-моделей

| Модель | Тип | Surrogate Key | Описание |
|--------|-----|---------------|----------|
| `fact_sales` | Transaction | `sale_sk` | Одна строка = одна order_line. COGS через recipe explosion. |
| `fact_inventory_movements` | Transaction | `movement_sk` | Одна строка = одно движение запасов |
| `fact_inventory_balance` | Periodic snapshot | `balance_sk` | Ежедневный снимок остатков; running sum с adjustment_qty |
| `fact_operation_log` | Transaction | `event_sk` | Событийный журнал операций (MANUAL_PRICE_OVERRIDE и др.) |
| `fact_order_lifecycle` | Accumulating snapshot | `order_lifecycle_sk` | Жизненный цикл заказа: все переходы статусов с таймстампами |
| `fact_reviews` | Transaction | `review_sk` | Одна строка = один отзыв |

### 5.3. fact_sales — расчёт COGS (Cost of Goods Sold)

COGS теперь рассчитывается **через `dim_menu_item.cost_price`** — предрассчитанную
себестоимость, полученную на этапе построения измерения через recipe explosion
с Point-in-Time costing ингредиентов по SCD2-истории.

**Алгоритм cost_price (в dim_menu_item):**

1. `ingredient_cost_pit`: строится временная SCD2-шкала стоимости каждого ингредиента (`LEAD(valid_from)` → `ing_valid_to`)
2. `recipe_cogs`: для каждой версии menu_item (item_id + valid_from) делается PIT-join
   к ingredient_cost_pit: `ing.ing_valid_from <= mi.valid_from AND (ing.ing_valid_to IS NULL OR ing.ing_valid_to > mi.valid_from)`
3. `cost_price = SUM(ri.qty_per_unit × ing.default_cost_per_unit)` — агрегация по составу рецепта
4. Fallback: `coalesce(cost_price, 0)` для блюд без рецепта

**Использование в fact_sales:**

```sql
-- COGS одной строкой: cost_price из dim_menu_item (PIT-join)
round(coalesce(
    coalesce(di_pit.cost_price, di_cur.cost_price),
    ol.base_price * 0.3  -- fallback: 30% от base_price
) * ol.quantity, 2) as cost_amount

-- Маржинальность:
round(ol.final_price * ol.quantity
    - coalesce(coalesce(di_pit.cost_price, di_cur.cost_price),
               ol.base_price * 0.3) * ol.quantity, 2) as margin_amount
```

Ранее в fact_sales был отдельный CTE `recipe_cogs_pit` с прямым расчётом себестоимости
(recipe_ingredients JOIN dim_ingredient.is_current). Перенос расчёта в dim_menu_item
упростил fact_sales на 20 строк и сделал COGS исторически корректным (PIT по valid_from).

### 5.4. fact_inventory_balance — daily snapshot с running sum

```sql
-- Агрегация движений по дням
movements_daily as (
    select
        event_time::date as snapshot_date,
        cafe_id, ingredient_id,
        sum(case when movement_type = 'RECEIPT' then quantity else 0 end) as received_qty,
        sum(case when movement_type = 'USAGE' then abs(quantity) else 0 end) as used_qty,
        sum(case when movement_type = 'WASTE' then abs(quantity) else 0 end) as wasted_qty,
        sum(case when movement_type = 'ADJUSTMENT' then quantity else 0 end) as adjustment_qty
    from stg_inventory_movements
    group by 1, 2, 3
),
-- Running sum: opening = кумулятивная сумма ПРЕДЫДУЩИХ дней
running_balance as (
    select
        snapshot_date, cafe_id, ingredient_id,
        sum(received_qty - used_qty - wasted_qty + adjustment_qty) over (
            partition by cafe_id, ingredient_id
            order by snapshot_date
            rows between unbounded preceding and 1 preceding
        ) as opening_balance,
        sum(received_qty - used_qty - wasted_qty + adjustment_qty) over (
            partition by cafe_id, ingredient_id
            order by snapshot_date
        ) as closing_balance,
        ...
    from movements_daily
)
```

### 5.5. fact_order_lifecycle — accumulating snapshot

Агрегирует все CDC-переходы статусов в один lifecycle на заказ:

```sql
-- Pivot статусов в колонки с таймстампами
lifecycle as (
    select
        order_id,
        min(event_ts) as created_at,
        max(case when status = 'PAID' then event_ts end) as paid_at,
        max(case when status = 'PREPARING' then event_ts end) as prep_started_at,
        max(case when status = 'READY' then event_ts end) as prep_finished_at,
        max(case when status = 'DISPATCHED' then event_ts end) as dispatched_at,
        max(case when status = 'COMPLETED' then event_ts end) as completed_at,
        max(case when status = 'CANCELLED' then true else false end) as is_cancelled
    from transitions
    group by order_id
)
-- Расчёт длительностей
round(extract(epoch from (prep_finished_at - prep_started_at)) / 60.0, 2) as prep_duration_min,
round(extract(epoch from (completed_at - dispatched_at)) / 60.0, 2) as delivery_duration_min,
```

### 5.6. fact_reviews

Присоединяется к `stg_orders` через `order_id` для получения `cafe_id` и `customer_id`,
затем резолвит dimension SK через PIT-join:

```sql
select
    {{ surrogate_key('r.review_id', 'r.event_time') }} as review_sk,
    r.order_id,
    coalesce(dd.date_sk, 0::ubigint) as date_sk,
    coalesce(dc_pit.cafe_sk, dc_cur.cafe_sk, 0::ubigint) as cafe_sk,
    coalesce(dcust_pit.cust_sk, dcust_cur.cust_sk, 0::ubigint) as cust_sk,
    coalesce(de_pit.emp_sk, de_cur.emp_sk, 0::ubigint) as employee_sk,
    r.rating, r.comment, r.event_time as created_at
from stg_order_reviews r
inner join stg_orders o on r.order_id = o.order_id
```

### 5.7. fact_operation_log

Лёгкая факт-модель: события операций с флагом `is_manual_override`, который берётся
напрямую из staging:

```sql
select
    cast('0x' || substr(md5(...), 1, 15) as ubigint) as event_sk,
    coalesce(dd.date_sk, 0::ubigint) as date_sk,
    se.entity_type,
    se.event_type,
    se.entity_id,
    coalesce(de_pit.emp_sk, de_cur.emp_sk) as emp_sk,
    se.occurred_at,
    try_cast(se.is_manual_override as boolean) as is_manual_override
from stg_operation_events se
```

### 5.8. Incremental-паттерн

Все факты используют одинаковый паттерн инкрементальной загрузки:

```sql
{{ config(
    materialized='incremental',
    unique_key='sale_sk'
) }}
-- ...
{% if is_incremental() %}
where event_time > (select max(created_at) from {{ this }})
{% endif %}
```

При первом запуске (`dbt run --full-refresh`) условие `is_incremental()` = false —
загружаются все данные. При последующих — только новые строки.

---

## 6. KPI Models (models/kpi/) — 6 моделей

KPI-модели агрегируют факты и измерения в бизнес-метрики. Материализованы как **table**.

### 6.1. Перечень KPI

| # | Модель | Тип | Назначение |
|---|--------|-----|-----------|
| 1 | `kpi_prep_time` | Operational | Среднее/медиана/p95 время приготовления по кафе и дате |
| 2 | `kpi_revenue_with_cogs` | Operational | Выручка, COGS, маржинальность (net_revenue, margin_pct) |
| 3 | `kpi_delay_deficit_correlation` | Diagnostic | Корреляция Пирсона между задержками заказов и waste ингредиентов |
| 4 | `kpi_cancellation_funnel` | Diagnostic | Воронка отмен: dropoff на каждом переходе статуса |
| 5 | `kpi_spoilage_risk` | Prescriptive | Индекс риска порчи (SRI) с рекомендациями auto-promo |
| 6 | `kpi_bottleneck_index` | Prescriptive | Почасовой индекс узких мест доставки; триггер +20 мин |

### 6.2. kpi_prep_time — операционная метрика времени приготовления

```sql
-- Источник: fact_order_lifecycle (только неотменённые заказы с prep-данными)
select
    formal_date as report_date,
    cafe_id, cafe_name,
    count(*) as orders_count,
    round(avg(prep_minutes), 2) as avg_prep_time_min,
    round(min(prep_minutes), 2) as min_prep_time_min,
    round(max(prep_minutes), 2) as max_prep_time_min,
    round(percentile_cont(0.5) within group (order by prep_minutes), 2) as p50_prep_time_min,
    round(percentile_cont(0.95) within group (order by prep_minutes), 2) as p95_prep_time_min
from prep_metrics
group by 1, 2, 3
```

### 6.3. kpi_revenue_with_cogs — финансовая KPI

```sql
select
    dd.formal_date as report_date,
    dc.cafe_id, dc.name as cafe_name,
    count(distinct fs.order_id) as total_orders,
    sum(fs.quantity) as total_items_sold,
    round(sum(fs.base_amount), 2) as gross_revenue,
    round(sum(fs.discount_amount), 2) as total_discounts,
    round(sum(fs.final_amount), 2) as net_revenue,
    round(sum(fs.cost_amount), 2) as total_cogs,
    round(sum(fs.margin_amount), 2) as gross_margin,
    round(sum(fs.margin_amount) / nullif(sum(fs.final_amount), 0) * 100, 2) as margin_pct
from fact_sales fs
left join dim_date dd on dd.date_sk = fs.date_sk
left join dim_cafe dc on dc.cafe_sk = fs.cafe_sk
group by 1, 2, 3
```

### 6.4. kpi_delay_deficit_correlation — корреляция Пирсона

Диагностическая KPI: есть ли связь между задержками приготовления и объёмом списаний?

```sql
-- Формула коэффициента корреляции Пирсона: r = cov(X,Y) / (σₓ × σᵧ)
-- Шаг 1: daily_waste — списания (WASTE) по дням и кафе
-- Шаг 2: daily_prep — среднее время приготовления по дням и кафе
-- Шаг 3: paired — объединение waste и prep по (cafe_sk, date)
-- Шаг 4: means — средние и стандартные отклонения
-- Шаг 5: covars — ковариация
-- Результат:
round(c.covar / nullif(m.std_prep * m.std_waste, 0), 4) as correlation_coefficient,
case
    when r > 0.5 then 'Strong positive: waste spikes correlate with delays'
    when r > 0.3 then 'Moderate positive correlation'
    when r < -0.3 then 'Negative correlation (unexpected)'
    else 'Weak or no correlation'
end as diagnosis
```

**Примечание**: `correlation_coefficient` может быть NULL, когда `std_prep * std_waste = 0`
(нет вариации в данных — знаменатель Пирсона равен нулю). Это допустимый случай,
тест `not_null` на этой колонке отключён.

### 6.5. kpi_cancellation_funnel — воронка отмен

Анализирует все статусные переходы (`stg_orders_all_transitions`) и рассчитывает
процент оттока (dropoff) между этапами:

```
CREATED → PAID → PREPARING → READY → DISPATCHED → COMPLETED
   ↓ dropoff   ↓ dropoff        ↓ dropoff
```

```sql
-- Процент оттока между этапами:
greatest(0.00, least(100.00,
    round((stage_created - stage_paid) * 100.0
          / nullif(stage_created, 0), 2)
)) as dropoff_created_to_paid_pct

-- Диагностика узкого места:
case greatest(
    coalesce(stage_created - stage_paid, 0),
    coalesce(stage_paid - stage_preparing, 0),
    coalesce(stage_preparing - stage_ready, 0)
)
    when ... then 'PAID→PREPARING: order acceptance bottleneck'
    when ... then 'PREPARING→READY: kitchen bottleneck'
    ...
end as bottleneck_stage
```

### 6.6. kpi_spoilage_risk — prescriptive KPI (Spoilage Risk Index)

Самая сложная KPI (131 строка). Рассчитывает **Spoilage Risk Index (SRI)**:

```
SRI = weighted_remaining_stock / avg_7day_daily_consumption
```

- **SRI > 0.8**: `RISK: Auto-promo recommended` — ингредиент близок к истечению, нужна акция
- **SRI > 0.5**: `WARNING: Monitor stock levels`
- **SRI ≤ 0.5**: `OK: Normal inventory turnover`

Компоненты:
- `daily_consumption`: среднее потребление за 7 дней (movement_type = 'USAGE')
- `current_stock`: текущий баланс = RECEIPT − USAGE − WASTE + ADJUSTMENT
- `expiring_soon`: взвешенный остаток с учётом срока годности:
  - Истекает ≤ 3 дня: коэффициент ×1.5
  - Остальное: коэффициент ×0.5
- `affected_menu_items`: список блюд, использующих этот ингредиент (для auto-promo)

### 6.7. kpi_bottleneck_index — prescriptive KPI (Delivery Bottleneck)

Почасовой анализ доставок:

```
bottleneck_pct = deliveries_with_wait_gt_15min / total_deliveries × 100
```

- **bottleneck_pct > 40%**: `BOTTLENECK: +20 min estimated_delivery_time, hide from aggregators`
- **bottleneck_pct > 40%** (одиночный час): `WARNING: Monitoring threshold exceeded (single hour)`
- **Иначе**: `OK`

**Примечание**: `bottleneck_pct` может быть NULL, когда `deliveries_with_long_wait = 0`
(нет данных о доставках). Тест `not_null` отключён.

---

## 7. Tests (tests/) — 21 data-тест + 1 generic-тест

### 7.1. Декларативные тесты (schema.yml)

В `models/schema.yml` определено **198 тестов** (not_null + unique + relationships + generic):

| Категория | Количество | Примеры |
|-----------|-----------|---------|
| not_null | ~126 | Все surrogate key, натуральные ключи, обязательные поля |
| unique | ~25 | Все surrogate key (cafe_sk, cust_sk, ...), натуральные ключи staging |
| relationships | ~22 | FK-ограничения от фактов к измерениям (с учётом nullable) |
| unique_current_per_nk | 6 | dim_cafe, dim_employee, dim_menu_item, dim_ingredient, dim_customer, dim_address |
| Прочие | ~19 | — |

### 7.2. Data-тесты (SQL-based)

**SCD2-тесты:**

| Тест | Проверка |
|------|---------|
| `test_scd2_valid_to` | `valid_to IS NULL OR valid_to > valid_from` (на примере dim_cafe) |
| `test_scd2_unique_current` | Не более одной `is_current = true` на натуральный ключ (UNION ALL по всем dim) |

**Факт-тесты на целостность ссылок:**

| Тест | Проверка |
|------|---------|
| `test_sales_orphans` | Каждый `order_id` в fact_sales есть в stg_orders |
| `test_reviews_orphans` | Каждый `order_id` в fact_reviews есть в stg_orders |
| `test_order_lifecycle_orphans` | Каждый `order_id` в fact_order_lifecycle есть в stg_orders |
| `test_order_lines_item_refs` | Каждый `item_id` в stg_order_lines есть в stg_menu_items |
| `test_inventory_movements_refs` | У каждого движения валидные cafe_sk и ingredient_sk |

**Факт-тесты на бизнес-логику:**

| Тест | Проверка |
|------|---------|
| `test_sales_final_amount` | `final_amount ≈ base_amount × (1 − discount_pct/100)` |
| `test_margin_calculation` | `margin_amount ≈ final_amount − cost_amount` |
| `test_sales_driver_ref_delivery` | DELIVERY-заказы: `driver_sk > 0` ссылается на dim_employee |
| `test_sales_server_ref_dinein` | DINE_IN-заказы: `server_sk > 0` ссылается на dim_employee |
| `test_prep_duration` | `prep_duration_min >= 0` |
| `test_inventory_balance_consistency` | `closing_balance ≈ opening_balance + received − used − wasted + adjustment` |

**KPI-тесты:**

| Тест | Проверка |
|------|---------|
| `test_kpi_revenue` | `net_revenue >= 0`, `margin_pct` в диапазоне [-100, 100] |
| `test_cancellation_funnel` | Все dropoff-проценты в диапазоне [0, 100] |
| `test_bottleneck_index` | `bottleneck_pct` в [0, 100] |
| `test_spoilage_risk` | `spoilage_risk_index >= 0` |
| `test_kpi_prep_time` | Все prep-метрики неотрицательны |
| `test_kpi_delay_waste_correlation` | `correlation_coefficient` в [-1, 1] (если не NULL) |
| `test_cancellation_rate_pct` | `cancellation_rate_pct` в [0, 100] |

### 7.3. Generic-тест: unique_current_per_nk

```sql
{% test unique_current_per_nk(model, natural_key) %}
    with current_dupes as (
        select
            {{ natural_key }},
            count(*) as current_count
        from {{ model }}
        where is_current = true
        group by {{ natural_key }}
        having count(*) > 1
    )
    select * from current_dupes
{% endtest %}
```

Проверяет, что для каждого натурального ключа существует не более одной строки
с `is_current = true`. Используется для всех 6 SCD2-измерений через `schema.yml`.

### 7.4. Relationships-тесты (новые)

Добавлены декларативные `relationships`-тесты для проверки ссылочной целостности
FK всех фактов к измерениям:

| Факт | FK колонки | Измерение | Nullable |
|------|-----------|-----------|----------|
| `fact_sales` | `date_sk, cafe_sk, item_sk, cust_sk, address_sk` | dim_date, dim_cafe, dim_menu_item, dim_customer, dim_address | Нет |
| `fact_sales` | `server_sk, driver_sk` | dim_employee | Да (where: ... is not null) |
| `fact_order_lifecycle` | `date_sk, cafe_sk, cust_sk` | dim_date, dim_cafe, dim_customer | Нет |
| `fact_order_lifecycle` | `waiter_sk` | dim_employee | Да |
| `fact_inventory_movements` | `date_sk, cafe_sk, ingredient_sk` | dim_date, dim_cafe, dim_ingredient | Нет |
| `fact_inventory_balance` | `date_sk, cafe_sk, ingredient_sk` | dim_date, dim_cafe, dim_ingredient | Нет |
| `fact_operation_log` | `date_sk, emp_sk` | dim_date, dim_employee | Да (emp_sk) |
| `fact_reviews` | `date_sk, cafe_sk, cust_sk, employee_sk` | dim_date, dim_cafe, dim_customer, dim_employee | Да (employee_sk) |

Nullable FK обрабатываются через `config.where`:
```yaml
- name: server_sk
  tests:
    - relationships:
        arguments:
          to: ref('dim_employee')
          field: emp_sk
        config:
          where: server_sk is not null
```

---

## 8. Macros (macros/) — 5 макросов

| Макрос | Назначение | Использование |
|--------|-----------|--------------|
| `surrogate_key` | Генерация детерминированного SK: `0x + MD5(nk_valid_from)[1:15] → UBIGINT` | Все dim и fact |
| `silver_source` | Чтение Iceberg Parquet из S3: `read_parquet('s3://silver/...')` | Все stg |
| `scd2_lead` | LEAD(valid_from) + is_current (опциональный, не используется напрямую) | Документирован |
| `add_adjustment_qty` | ALTER TABLE для добавления колонки adjustment_qty (DDL-миграция) | Ручной вызов |
| `get_counts` | Дебаг-вывод количества строк в моделях | Ручной вызов: `dbt run-operation get_counts` |

### 8.1. surrogate_key

```sql
{% macro surrogate_key(nk, valid_from) %}
    cast('0x' || substr(md5(concat(
        cast({{ nk }} as varchar),
        '_',
        cast({{ valid_from }} as varchar)
    )), 1, 15) as ubigint)
{% endmacro %}
```

**Важно**: этот макрос ожидает ДВА аргумента (nk и valid_from). В dim_date и
fact_inventory_balance, где surrogate key формируется по другой логике, формула
встроена inline либо в аргументе конструируется составной ключ:

```sql
-- dim_date: ключ только по дате
cast('0x' || substr(md5(d::varchar || '_' || d::varchar), 1, 15) as ubigint)

-- fact_inventory_balance: составной ключ
{{ surrogate_key("rb.cafe_id::varchar || '_' || rb.ingredient_id::varchar", 'rb.snapshot_date') }}
```

---

## 9. Запуск и использование (Usage)

### 9.1. Основные команды

```bash
# Полный прогон всех моделей (stage → dim → fact → kpi)
dbt run

# Полный прогон с полной перезагрузкой (игнорирует incremental)
dbt run --full-refresh

# Запуск конкретной модели
dbt run --select kpi_prep_time

# Запуск модели и всех downstream-зависимостей (+)
dbt run --select dim_cafe+

# Запуск всех upstream-зависимостей и модели (++)
dbt run --select +fact_sales

# Прогон тестов
dbt test

# Тесты для конкретной модели
dbt test --select fact_sales

# Генерация документации
dbt docs generate
dbt docs serve                    # http://localhost:8080
```

### 9.2. Порядок выполнения (DAG)

dbt автоматически определяет порядок на основе `{{ ref() }}`:

```
Stage (view) → Dim (table) → Fact (incremental) → KPI (table)
```

Модели внутри одного слоя могут выполняться параллельно (кроме dim_employee,
который зависит от dim_cafe).

### 9.3. Статус тестов

По состоянию на июль 2026: **197/198 тестов проходят**. 1 тест падает на KPI,
где данные времени выполнения отсутствуют (prescriptive-тест ожидает
ненулевых данных, которые могут отсутствовать при ограниченном периоде симуляции).

---

## 10. Соглашения об именовании (Naming Conventions)

| Тип объекта | Префикс | Пример |
|------------|---------|--------|
| Staging | `stg_` | `stg_cafes`, `stg_order_lines` |
| Dimension | `dim_` | `dim_cafe`, `dim_employee` |
| Fact | `fact_` | `fact_sales`, `fact_order_lifecycle` |
| KPI | `kpi_` | `kpi_prep_time`, `kpi_spoilage_risk` |
| Тесты | `test_` | `test_scd2_valid_to` |

| Тип ключа | Суффикс | Пример |
|-----------|---------|--------|
| Surrogate key измерения | `_sk` | `cafe_sk`, `cust_sk`, `emp_sk` |
| Surrogate key факта | `_sk` | `sale_sk`, `review_sk`, `movement_sk` |
| Натуральный ключ | `_id` | `cafe_id`, `customer_id`, `order_id` |
| Surrogate key сотрудника | `_sk` | `server_sk` (официант), `driver_sk` (курьер), `employee_sk` (review), `waiter_sk` (lifecycle), `emp_sk` (dimension) |

### 10.1. Соглашения по FK в фактах

| FK | Измерение | SK |
|----|----------|-----|
| `cafe_sk` | `dim_cafe` | `cafe_sk` |
| `cust_sk` | `dim_customer` | `cust_sk` |
| `item_sk` | `dim_menu_item` | `item_sk` |
| `server_sk` | `dim_employee` | `emp_sk` |
| `driver_sk` | `dim_employee` | `emp_sk` |
| `address_sk` | `dim_address` | `address_sk` |
| `waiter_sk` | `dim_employee` | `emp_sk` |
| `employee_sk` | `dim_employee` | `emp_sk` |
| `ingredient_sk` | `dim_ingredient` | `ingredient_sk` |
| `date_sk` | `dim_date` | `date_sk` |

---

## 11. Docker и инфраструктура

Для работы проекта необходимы запущенные сервисы:

```bash
docker compose up -d postgres minio redpanda debezium
```

Проверка доступности MinIO: `http://localhost:9001` (консоль)
Данные Silver-слоя: `s3://silver/iceberg-warehouse/`
Данные Bronze CDC: `s3://bronze/cdc/orders/`

### 11.1. Восстановление из резервной копии DuckDB

```bash
cp /backups/dev_backup.duckdb target/analytics.duckdb
dbt run                     # пересоберёт Gold-слой
dbt test                    # провалидирует
```

---

## Приложение A: Полный перечень моделей (33 модели)

| # | Модель | Слой | materialized | Строк SQL |
|---|--------|------|-------------|-----------|
| 1 | `stg_cafes` | stage | view | 17 |
| 2 | `stg_employees` | stage | view | 18 |
| 3 | `stg_menu_items` | stage | view | 17 |
| 4 | `stg_ingredients` | stage | view | 17 |
| 5 | `stg_customers` | stage | view | 11 |
| 6 | `stg_customer_addresses` | stage | view | 9 |
| 7 | `stg_categories` | stage | view | 5 |
| 8 | `stg_recipe_ingredients` | stage | view | 9 |
| 9 | `stg_orders` | stage | view | 19 |
| 10 | `stg_order_lines` | stage | view | 21 |
| 11 | `stg_order_reviews` | stage | view | 11 |
| 12 | `stg_inventory_movements` | stage | view | 14 |
| 13 | `stg_operation_events` | stage | view | 13 |
| 14 | `stg_orders_all_transitions` | stage | view | 50 |
| 15 | `dim_date` | dim | table | 25 |
| 16 | `dim_cafe` | dim | table | 18 |
| 17 | `dim_customer` | dim | table | 17 |
| 18 | `dim_employee` | dim | table | 34 |
| 19 | `dim_menu_item` | dim | table | 29 |
| 20 | `dim_ingredient` | dim | table | 18 |
| 21 | `dim_address` | dim | table | 15 |
| 22 | `fact_sales` | fact | incremental | 95 |
| 23 | `fact_inventory_movements` | fact | incremental | 43 |
| 24 | `fact_inventory_balance` | fact | incremental | 71 |
| 25 | `fact_operation_log` | fact | incremental | 30 |
| 26 | `fact_order_lifecycle` | fact | incremental | 77 |
| 27 | `fact_reviews` | fact | incremental | 28 |
| 28 | `kpi_prep_time` | kpi | table | 28 |
| 29 | `kpi_revenue_with_cogs` | kpi | table | 17 |
| 30 | `kpi_delay_deficit_correlation` | kpi | table | 71 |
| 31 | `kpi_cancellation_funnel` | kpi | table | 68 |
| 32 | `kpi_spoilage_risk` | kpi | table | 131 |
| 33 | `kpi_bottleneck_index` | kpi | table | 61 |

## Приложение B: Полный перечень тестов (21 data-тест)

| # | Тест | Тип |
|---|------|-----|
| 1 | `test_scd2_valid_to` | SCD2 |
| 2 | `test_scd2_unique_current` | SCD2 |
| 3 | `test_sales_orphans` | Referential integrity |
| 4 | `test_reviews_orphans` | Referential integrity |
| 5 | `test_order_lifecycle_orphans` | Referential integrity |
| 6 | `test_order_lines_item_refs` | Referential integrity |
| 7 | `test_inventory_movements_refs` | Referential integrity |
| 8 | `test_sales_final_amount` | Business logic |
| 9 | `test_margin_calculation` | Business logic |
| 10 | `test_sales_driver_ref_delivery` | Business logic |
| 11 | `test_sales_server_ref_dinein` | Business logic |
| 12 | `test_prep_duration` | Business logic |
| 13 | `test_inventory_balance_consistency` | Business logic |
| 14 | `test_kpi_revenue` | KPI validation |
| 15 | `test_cancellation_funnel` | KPI validation |
| 16 | `test_bottleneck_index` | KPI validation |
| 17 | `test_spoilage_risk` | KPI validation |
| 18 | `test_kpi_prep_time` | KPI validation |
| 19 | `test_kpi_delay_waste_correlation` | KPI validation |
| 20 | `test_cancellation_rate_pct` | KPI validation |
| 21 | `generic/unique_current_per_nk` | Generic test definition |
