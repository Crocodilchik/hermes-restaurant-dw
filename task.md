# Концептуальная модель, KPI, Оценки масштаба

## KPI-матрица (Операционные, Диагностические, Предписывающие)
| Уровень KPI | Название метрики | Описание и источник данных | Триггер и Предписывающее действие |
| :--- | :--- | :--- | :--- |
| **Операционный** (Что происходит?) | **Среднее время стадии PREPARING→READY** | `AVG(prep_finished_at - prep_started_at)` из `fact_order_lifecycle`. | Мониторинг в реальном времени. Визуализация на дашборде кухни. |
| **Операционный** | **Выручка с учетом динамической себестоимости (COGS)** | `SUM(ol.final_price * ol.quantity) - SUM(dynamic_cost_amount)` | Ежедневный отчет маржинальности для управляющего кафе. |
| **Диагностический** (Почему это происходит?) | **Коэффициент корреляции задержек и дефицита ингредиентов** | Оконная функция: корреляция между ручными правками в `operation_log` (Redpanda), всплесками `WASTE` и ростом времени стадии `PREPARING`. | Выявление скрытых причин падения NPS: "Задержки в кафе №5 вызваны не нехваткой персонала, а частой подменой ингредиентов из-за брака". |
| **Диагностический** | **Воронка отмен по стадиям (Funnel Drop-off)** | Расчет времени жизни заказа на каждой стадии через `LAG()`/`LEAD()` по CDC-событиям статусов. | Определение "узкого горлышка": если 30% отмен происходит на стадии `PAID` → `PREPARING`, проблема в подтверждении заказа. |
| **Предписывающий** | **Индекс риска порчи (Spoilage Risk Index)** | `(Сумма остатков ингредиента с весом по сроку годности) / (Средняя скорость расхода за 7 дней)` | **Триггер:** Значение > 0.8. <br>**Действие:** Авто-создание промокода на блюда с этим ингредиентом и push-уведомление клиентам в радиусе 2 км, либо задача менеджеру на списание. |
| **Предписывающий** | **Kitchen-Delivery Bottleneck Index** | Доля заказов, где `wait_time_for_driver` > 15 мин при общем объеме заказов > X в час. | **Триггер:** Превышение порога в 40% случаев за 2 часа. <br>**Действие:** Алгоритм автоматически увеличивает `estimated_delivery_time` для новых заказов на +20 мин и временно скрывает кафе из агрегаторов. |

---
```

# 📦 СХЕМЫ БАЗ ДАННЫХ

## 1. `02_oltp_schema.sql`

```sql
-- ==========================================
-- 1. БАЗОВЫЕ СПРАВОЧНИКИ
-- ==========================================
CREATE TABLE cafes (
    cafe_id BIGINT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    city VARCHAR(50),
    address TEXT,
    status VARCHAR(20) CHECK (status IN ('OPEN', 'RENOVATION', 'CLOSED')),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE employees (
    employee_id BIGINT PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    role VARCHAR(20) CHECK (role IN ('COOK', 'WAITER', 'COURIER', 'ADMIN', 'MANAGER')),
    cafe_id BIGINT REFERENCES cafes(cafe_id),
    status VARCHAR(20) DEFAULT 'ACTIVE',
    hire_date DATE,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE customers (
    customer_id UUID PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    phone VARCHAR(20),
    loyalty_tier VARCHAR(20) DEFAULT 'GUEST',
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE customer_addresses (
    address_id UUID PRIMARY KEY,
    customer_id UUID REFERENCES customers(customer_id),
    address_text TEXT NOT NULL,
    is_default BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (customer_id, address_id) 
);

-- ==========================================
-- 2. МЕНЮ И РЕЦЕПТУРЫ
-- ==========================================
CREATE TABLE categories (
    category_id BIGINT PRIMARY KEY,
    name VARCHAR(50) NOT NULL
);

CREATE TABLE menu_items (
    item_id BIGINT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    category_id BIGINT REFERENCES categories(category_id),
    selling_price DECIMAL(10,2),
    is_active BOOLEAN DEFAULT TRUE,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE recipe_ingredients (
    item_id BIGINT REFERENCES menu_items(item_id),
    ingredient_id BIGINT REFERENCES ingredients(ingredient_id), 
    qty_per_unit DECIMAL(10,4),
    PRIMARY KEY (item_id, ingredient_id)
);

CREATE TABLE ingredients (
    ingredient_id BIGINT PRIMARY KEY,
    name VARCHAR(100),
    unit VARCHAR(20) CHECK (unit IN ('g', 'ml', 'pcs', 'kg')),
    default_cost_per_unit DECIMAL(10,4),
    default_shelf_life_days INT, 
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- ==========================================
-- 3. ЗАКАЗЫ И СТРОКИ ЧЕКА
-- ==========================================
CREATE TABLE orders (
    order_id UUID PRIMARY KEY,
    cafe_id BIGINT REFERENCES cafes(cafe_id),
    customer_id UUID REFERENCES customers(customer_id),
    address_id UUID, FOREIGN KEY (customer_id, address_id) REFERENCES customer_addresses(customer_id, address_id),
    order_type VARCHAR(20) CHECK (order_type IN ('DINE_IN', 'PICKUP', 'DELIVERY')), status VARCHAR(30) CHECK (status IN ('CREATED','PAID', 'PREPARING', 'READY', 'DISPATCHED', 'PICKED_UP', 'COMPLETED', 'CANCELLED')),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    waiter_id BIGINT REFERENCES employees(employee_id),
    driver_id BIGINT REFERENCES employees(employee_id),
    estimated_delivery_time TIMESTAMPTZ,
    actual_delivery_time TIMESTAMPTZ
);

CREATE TABLE order_lines (
    line_id UUID PRIMARY KEY,
    order_id UUID REFERENCES orders(order_id),
    item_id BIGINT REFERENCES menu_items(item_id),
    base_price DECIMAL(10,2),
    discount_pct DECIMAL(5,2) DEFAULT 0 CHECK (discount_pct BETWEEN 0 AND 100),
    final_price DECIMAL(10,2) GENERATED ALWAYS AS (base_price * (1 - discount_pct/100)) STORED,
    quantity INT CHECK (quantity > 0),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE order_reviews (
    review_id UUID PRIMARY KEY,
    order_id UUID REFERENCES orders(order_id),
    employee_id BIGINT REFERENCES employees(employee_id),
    rating INT CHECK (rating BETWEEN 0 AND 5),
    comment TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- ==========================================
-- 4. ДВИЖЕНИЕ ПРОДУКТОВ (Инвентарь)
-- ==========================================
CREATE TABLE inventory_movements (
    movement_id BIGSERIAL PRIMARY KEY,
    cafe_id BIGINT REFERENCES cafes(cafe_id),
    ingredient_id BIGINT REFERENCES ingredients(ingredient_id),
    movement_type VARCHAR(20) CHECK (movement_type IN ('RECEIPT', 'USAGE', 'WASTE', 'ADJUSTMENT')),
    quantity DECIMAL(10,4) CHECK (quantity != 0),
    order_line_id UUID REFERENCES order_lines(line_id), 
    expiration_date DATE,  
    reference_id VARCHAR(100), 
    created_at TIMESTAMPTZ DEFAULT NOW()
);

```

---

## 2. `07_star_schema_ddl.sql`

```sql
-- ==========================================
-- 1. ИЗМЕРЕНИЯ (DIMENSIONS) с поддержкой SCD2
-- ==========================================
-- Суррогатные ключи (SK) генерируются в DBT: md5(nk || '_' || valid_from)::bigint

CREATE TABLE dim_date (
    date_sk INT PRIMARY KEY,
    formal_date DATE,
    year INT, month INT, day INT, quarter INT,
    is_weekend BOOLEAN, is_holiday BOOLEAN
);

CREATE TABLE dim_cafe (
    cafe_sk BIGINT PRIMARY KEY,
    cafe_id BIGINT,                     -- Natural Key
    name VARCHAR, city VARCHAR, address TEXT,
    status VARCHAR,
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
);

CREATE TABLE dim_employee (
    emp_sk BIGINT PRIMARY KEY,
    employee_id BIGINT,                 -- Natural Key
    full_name VARCHAR, role VARCHAR,
    cafe_sk BIGINT,
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
);

CREATE TABLE dim_menu_item (
    item_sk BIGINT PRIMARY KEY,
    item_id BIGINT,                     -- Natural Key
    name VARCHAR, category VARCHAR,
    selling_price DECIMAL, cost_price DECIMAL,
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
);

CREATE TABLE dim_customer (
    cust_sk BIGINT PRIMARY KEY,
    customer_id UUID,                   -- Natural Key
    name VARCHAR, email VARCHAR,
    loyalty_tier VARCHAR,
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
);

CREATE TABLE dim_address (
    address_sk BIGINT PRIMARY KEY,
    address_id UUID,                    -- Natural Key
    address_text TEXT,
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
);

CREATE TABLE dim_ingredient (
    ingredient_sk BIGINT PRIMARY KEY,
    ingredient_id BIGINT,
    name VARCHAR(100),
    unit VARCHAR(20),
    default_cost_per_unit DECIMAL(10,4),
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
);

-- ==========================================
-- 2. ТАБЛИЦЫ ФАКТОВ (FACTS)
-- ==========================================

-- 📊 fact_sales: Транзакционный факт. Гранулярность = 1 строка чека (line_id)
CREATE TABLE fact_sales (
    sale_sk BIGINT PRIMARY KEY,
    order_line_id UUID UNIQUE NOT NULL,
    order_id UUID,
    date_sk INT REFERENCES dim_date(date_sk),
    cafe_sk BIGINT REFERENCES dim_cafe(cafe_sk),
    item_sk BIGINT REFERENCES dim_menu_item(item_sk),
    cust_sk BIGINT REFERENCES dim_customer(cust_sk),
    address_sk BIGINT REFERENCES dim_address(address_sk),
    server_sk BIGINT REFERENCES dim_employee(emp_sk),
    driver_sk BIGINT REFERENCES dim_employee(emp_sk),
    quantity INT,
    base_amount DECIMAL(10,2),
    discount_amount DECIMAL(10,2),
    final_amount DECIMAL(10,2),
    cost_amount DECIMAL(10,2),         -- Рассчитывается в DBT через взрыв рецепта (dynamic COGS)
    margin_amount DECIMAL(10,2),       -- final_amount - cost_amount
    order_type VARCHAR(20),
    created_at TIMESTAMPTZ
);

-- ⏱️ fact_order_lifecycle: Accumulating Snapshot. Для KPI времени и статусов
CREATE TABLE fact_order_lifecycle (
    order_id UUID PRIMARY KEY,
    date_sk INT REFERENCES dim_date(date_sk),
    cafe_sk BIGINT REFERENCES dim_cafe(cafe_sk),
    cust_sk BIGINT REFERENCES dim_customer(cust_sk),
    waiter_sk BIGINT REFERENCES dim_employee(emp_sk),
    driver_sk BIGINT REFERENCES dim_employee(emp_sk),
    created_at TIMESTAMPTZ, 
    paid_at TIMESTAMPTZ,
    prep_started_at TIMESTAMPTZ, 
    prep_finished_at TIMESTAMPTZ,
    dispatched_at TIMESTAMPTZ, 
    completed_at TIMESTAMPTZ,
    prep_duration_min DECIMAL,
    delivery_duration_min DECIMAL,
    final_status VARCHAR(20),
    is_cancelled BOOLEAN
);

-- ⭐ fact_reviews: Транзакционный факт оценок
CREATE TABLE fact_reviews (
    review_sk BIGINT PRIMARY KEY,
    order_id UUID,
    date_sk INT REFERENCES dim_date(date_sk),
    cafe_sk BIGINT REFERENCES dim_cafe(cafe_sk),
    cust_sk BIGINT REFERENCES dim_customer(cust_sk),
    employee_sk BIGINT REFERENCES dim_employee(emp_sk), -- NULL если оценка общая
    rating INT,
    comment TEXT,
    created_at TIMESTAMPTZ
);

-- 📦 fact_inventory_movements: Транзакционный факт склада
CREATE TABLE fact_inventory_movements (
    movement_id BIGINT,
    date_sk INT REFERENCES dim_date(date_sk),
    cafe_sk BIGINT REFERENCES dim_cafe(cafe_sk),
    ingredient_sk BIGINT REFERENCES dim_ingredient(ingredient_sk),
    movement_type VARCHAR(20),
    quantity DECIMAL(10,4),
    order_line_id UUID,
    reference_id VARCHAR(100),
    created_at TIMESTAMPTZ,
    PRIMARY KEY (movement_id, date_sk)
);

-- 📆 fact_inventory_balance: Периодический снимок остатков (для KPI оборачиваемости и Spoilage Risk)
CREATE TABLE fact_inventory_balance (
    balance_sk BIGSERIAL PRIMARY KEY,
    date_sk INT REFERENCES dim_date(date_sk),
    cafe_sk BIGINT REFERENCES dim_cafe(cafe_sk),
    ingredient_sk BIGINT REFERENCES dim_ingredient(ingredient_sk),
    opening_balance DECIMAL(10,4),
    closing_balance DECIMAL(10,4),
    received_qty DECIMAL(10,4),
    used_qty DECIMAL(10,4),
    wasted_qty DECIMAL(10,4),
    snapshot_date DATE
);

-- 📝 fact_operation_log: Факт событий из Redpanda
CREATE TABLE fact_operation_log (
    event_sk VARCHAR PRIMARY KEY,
    date_sk INT REFERENCES dim_date(date_sk),
    entity_type VARCHAR, 
    event_type VARCHAR, 
    entity_id VARCHAR,
    emp_sk BIGINT REFERENCES dim_employee(emp_sk),  
    occurred_at TIMESTAMPTZ, 
    is_manual_override BOOLEAN
);
```

---

-- События (MANUAL_PRICE_OVERRIDE, KITCHEN_START и т.д.) будут отправляться генератором данных напрямую в топик Redpanda (Event Sourcing).
-- Поступление данных: 1000 ресторанов по 500 клиентов в день в среднем, каждый заказывает примерно по 5-7 позиций. Итого около 6 000 000 записей в день

---