-- =============================================================================
-- OLTP Schema — Restaurant Network
-- Current-state only. No SCD2. No history.
-- SCD2 is handled exclusively in the Silver layer via CDC.
-- =============================================================================

-- =============================================================================
-- 1. БАЗОВЫЕ СПРАВОЧНИКИ
-- =============================================================================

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

-- =============================================================================
-- 2. МЕНЮ И РЕЦЕПТУРЫ
-- =============================================================================

CREATE TABLE categories (
    category_id BIGINT PRIMARY KEY,
    name VARCHAR(50) NOT NULL
);

CREATE TABLE ingredients (
    ingredient_id BIGINT PRIMARY KEY,
    name VARCHAR(100),
    unit VARCHAR(20) CHECK (unit IN ('g', 'ml', 'pcs', 'kg')),
    default_cost_per_unit DECIMAL(10,4),
    default_shelf_life_days INT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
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

-- =============================================================================
-- 3. ЗАКАЗЫ И СТРОКИ ЧЕКА
-- =============================================================================

CREATE TABLE orders (
    order_id UUID PRIMARY KEY,
    cafe_id BIGINT REFERENCES cafes(cafe_id),
    customer_id UUID REFERENCES customers(customer_id),
    address_id UUID,
    order_type VARCHAR(20) CHECK (order_type IN ('DINE_IN', 'PICKUP', 'DELIVERY')),
    status VARCHAR(30) CHECK (status IN ('CREATED','PAID','PREPARING','READY','DISPATCHED','PICKED_UP','COMPLETED','CANCELLED')),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    waiter_id BIGINT REFERENCES employees(employee_id),
    driver_id BIGINT REFERENCES employees(employee_id),
    estimated_delivery_time TIMESTAMPTZ,
    actual_delivery_time TIMESTAMPTZ,
    FOREIGN KEY (customer_id, address_id) REFERENCES customer_addresses(customer_id, address_id)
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

-- =============================================================================
-- 4. УЧЁТ ТОВАРОВ (ИНВЕНТАРЬ)
-- =============================================================================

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

-- =============================================================================
-- PUBLICATION FOR DEBEZIUM CDC
-- =============================================================================
CREATE PUBLICATION debezium_pub FOR ALL TABLES;
