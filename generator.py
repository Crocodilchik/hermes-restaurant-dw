#!/usr/bin/env python3
"""
Hermes Restaurant DW — Async OLTP Data Generator with 5% Error Injection

Generates synthetic but realistic data and publishes it to PostgreSQL (OLTP).
Also publishes operation_events directly to Redpanda (Event Sourcing).

Usage:
    python generator.py              # full run (truncates existing data)
    python generator.py --no-clear   # append mode (skip truncation)
    python generator.py --seed 42    # custom random seed
"""

import selectors
import sys

import asyncio
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

# =============================================================================
# DETERMINISTIC UUID
# =============================================================================

def random_uuid() -> str:
    """Generate a deterministic UUID-like string seeded from the global random state.
    Replaces uuid.uuid4() for reproducibility under fixed seed."""
    return '{:04x}{:04x}-{:04x}-{:04x}-{:04x}-{:04x}{:04x}{:04x}'.format(
        random.getrandbits(16), random.getrandbits(16),
        random.getrandbits(16),
        random.getrandbits(16),
        random.getrandbits(16),
        random.getrandbits(16), random.getrandbits(16), random.getrandbits(16)
    )

# =============================================================================
# LOGGING
# =============================================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('generator.log'),
        logging.StreamHandler(sys.stderr)
    ]
)
logger = logging.getLogger(__name__)

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

# =============================================================================
# CONFIGURATION
# =============================================================================
import os

PG_HOST = os.environ.get("PG_HOST", "localhost")
PG_PORT = os.environ.get("PG_PORT", "5432")
PG_USER = os.environ.get("PG_USER", "oltp_user")
PG_PASS = os.environ.get("PG_PASSWORD", "oltp_pass")
PG_DB = os.environ.get("PG_DB", "oltp")

PG_CONNINFO = f"host={PG_HOST} port={PG_PORT} user={PG_USER} password={PG_PASS} dbname={PG_DB}"

REDPANDA_REST = os.environ.get("REDPANDA_REST_URL", "http://localhost:8082")
REDPANDA_BROKERS = os.environ.get("REDPANDA_BROKERS", "localhost:9092")
OPERATION_EVENTS_TOPIC = "operation_events"

# Generation targets
NUM_ORDERS = 10_000
NUM_INVENTORY_MOVEMENTS = 5_000
NUM_REVIEWS = 1_000          # ~10% of orders get a review
ERROR_RATE = 0.05            # 5% of records contain at least one error

# Reference data sizes
NUM_CAFES = 10
NUM_EMPLOYEES = 50
NUM_CUSTOMERS = 800
NUM_ADDRESSES = 500
NUM_CATEGORIES = 5
NUM_INGREDIENTS = 30
NUM_MENU_ITEMS = 15

NOW = datetime.now(timezone.utc)
PAST_START = NOW - timedelta(days=180)     # 6 months of history
FUTURE_THRESHOLD = NOW + timedelta(days=365 * 3)  # timestamps beyond this = error

VALID_TRANSITIONS = {
    "CREATED":    ["PAID", "CANCELLED"],
    "PAID":       ["PREPARING", "CANCELLED"],
    "PREPARING":  ["READY", "CANCELLED"],
    "READY":      ["DISPATCHED", "PICKED_UP", "CANCELLED"],
    "DISPATCHED": ["COMPLETED", "CANCELLED"],
    "PICKED_UP":  ["COMPLETED"],
    "COMPLETED":  [],
    "CANCELLED":  [],
}

# =============================================================================
# ERROR INJECTION FRAMEWORK
# =============================================================================

class ErrorManifest:
    """Tracks all injected errors for downstream verification.
    Required structure: error_id (UUID), error_type (enum), table, timestamp (ISO8601), details (dict)."""

    ERROR_TYPES = ["NULL_VALUE", "NEGATIVE_PRICE", "INVALID_TRANSITION", "FUTURE_TIMESTAMP", "DUPLICATE_PK"]

    def __init__(self):
        self.counts = {}
        self.records = []

    def record(self, table: str, error_type: str, details: dict):
        error_id = str(random_uuid())
        if error_type not in self.ERROR_TYPES:
            error_type = "NULL_VALUE"  # fallback
        self.counts[error_type] = self.counts.get(error_type, 0) + 1
        self.records.append({
            "error_id": error_id,
            "error_type": error_type,
            "table": table,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "details": details,
        })

    def total(self) -> int:
        return sum(self.counts.values())

    def summary(self) -> dict:
        return {
            "total_errors_injected": self.total(),
            "breakdown": dict(self.counts),
            "error_percentage": None,  # filled at end
        }

ERRORS = ErrorManifest()


def should_inject() -> bool:
    """5% error rate: exactly 5 in 100 records get an error."""
    return random.random() < ERROR_RATE


def pick_error_type(for_table: str) -> str:
    """Pick a random error type appropriate for the given table."""
    if for_table == "orders":
        return random.choice(["NULL_VALUE", "INVALID_TRANSITION", "FUTURE_TIMESTAMP", "DUPLICATE_PK"])
    elif for_table == "order_lines":
        return random.choice(["NULL_VALUE", "NEGATIVE_PRICE", "FUTURE_TIMESTAMP", "DUPLICATE_PK"])
    elif for_table == "order_reviews":
        return random.choice(["NULL_VALUE", "FUTURE_TIMESTAMP", "DUPLICATE_PK"])
    else:
        return random.choice(["NULL_VALUE", "NEGATIVE_PRICE", "FUTURE_TIMESTAMP"])


async def publish_corrupt_order(corrupt: dict, error_type: str):
    """Queue a corrupted order record for batched Redpanda CDC publish."""
    await _queue_corrupt_to_batch("orders", error_type, corrupt,
                                   "oltp.public.orders", "order_id")


async def publish_corrupt_order_line(corrupt: dict, error_type: str):
    """Queue a corrupted order_line record for batched Redpanda CDC publish."""
    await _queue_corrupt_to_batch("order_lines", error_type, corrupt,
                                   "oltp.public.order_lines", "line_id")


async def publish_corrupt_review(corrupt: dict, error_type: str):
    """Queue a corrupted review record for batched Redpanda CDC publish."""
    await _queue_corrupt_to_batch("order_reviews", error_type, corrupt,
                                   "oltp.public.order_reviews", "review_id")

# =============================================================================
# SEED DATA
# =============================================================================

CAFE_NAMES = [
    ("Солнечная Долина", "Москва"), ("Вечерний Баку", "Санкт-Петербург"),
    ("La Trattoria", "Москва"), ("Восточный Экспресс", "Казань"),
    ("Зелёный Сад", "Новосибирск"), ("Pan-Asian Corner", "Екатеринбург"),
    ("Grill House №7", "Москва"), ("Il Gusto", "Сочи"),
    ("Мясной Цех", "Нижний Новгород"), ("Bake & Brew", "Краснодар"),
]

CATEGORY_NAMES = ["Закуски", "Супы", "Горячее", "Десерты", "Напитки"]

EMPLOYEE_FIRST = ["Алексей", "Мария", "Дмитрий", "Ольга", "Сергей", "Анна", "Иван", "Елена",
                   "Павел", "Наталья", "Артём", "Виктория", "Максим", "Юлия", "Андрей"]
EMPLOYEE_LAST = ["Иванов", "Петрова", "Смирнов", "Кузнецова", "Попов", "Васильева",
                  "Соколов", "Михайлова", "Фёдоров", "Морозова", "Волков", "Зайцева"]

INGREDIENTS_DATA = [
    (1, "Мука пшеничная", "kg", 45.00, 180),
    (2, "Сахар", "kg", 60.00, 365),
    (3, "Масло сливочное", "kg", 800.00, 30),
    (4, "Яйцо куриное", "pcs", 8.00, 21),
    (5, "Говядина (вырезка)", "kg", 1200.00, 5),
    (6, "Куриное филе", "kg", 350.00, 4),
    (7, "Рис басмати", "kg", 120.00, 365),
    (8, "Помидоры черри", "kg", 280.00, 7),
    (9, "Сыр Пармезан", "kg", 1800.00, 60),
    (10, "Паста спагетти", "kg", 90.00, 365),
    (11, "Лосось", "kg", 2200.00, 3),
    (12, "Авокадо", "pcs", 150.00, 5),
    (13, "Оливковое масло", "ml", 0.80, 365),
    (14, "Чеснок", "kg", 300.00, 60),
    (15, "Сливки 33%", "ml", 0.50, 10),
    (16, "Шоколад тёмный", "kg", 900.00, 180),
    (17, "Кофе зёрна", "kg", 1500.00, 365),
    (18, "Молоко", "ml", 0.12, 7),
    (19, "Картофель", "kg", 40.00, 60),
    (20, "Лук репчатый", "kg", 35.00, 60),
    (21, "Морковь", "kg", 50.00, 30),
    (22, "Соевый соус", "ml", 0.60, 365),
    (23, "Имбирь", "kg", 400.00, 21),
    (24, "Креветки", "kg", 1600.00, 3),
    (25, "Базилик свежий", "kg", 600.00, 5),
    (26, "Мёд", "kg", 500.00, 365),
    (27, "Ванильный экстракт", "ml", 15.00, 365),
    (28, "Мука миндальная", "kg", 700.00, 90),
    (29, "Какао-порошок", "kg", 350.00, 365),
    (30, "Соль", "kg", 15.00, 730),
]

MENU_ITEMS_DATA = [
    (1, "Паста Карбонара", 3, 650.00),
    (2, "Стейк Рибай", 3, 2200.00),
    (3, "Лосось на гриле", 3, 1800.00),
    (4, "Цезарь с курицей", 1, 480.00),
    (5, "Томатный суп", 2, 350.00),
    (6, "Брауни", 4, 320.00),
    (7, "Чизкейк Нью-Йорк", 4, 420.00),
    (8, "Капучино", 5, 250.00),
    (9, "Латте", 5, 280.00),
    (10, "Рис с овощами", 3, 380.00),
    (11, "Креветки в соусе", 3, 950.00),
    (12, "Салат Греческий", 1, 390.00),
    (13, "Борщ", 2, 320.00),
    (14, "Поке с лососем", 1, 720.00),
    (15, "Эспрессо", 5, 180.00),
]

RECIPE_DATA = {
    1: [(10, 0.150), (9, 0.040), (3, 0.020), (15, 0.060), (4, 1.0), (14, 0.010), (30, 0.005)],
    2: [(5, 0.300), (3, 0.015), (14, 0.005), (19, 0.200), (13, 0.010), (30, 0.005)],
    3: [(11, 0.200), (13, 0.015), (8, 0.080), (25, 0.005), (14, 0.005)],
    4: [(6, 0.120), (8, 0.080), (9, 0.030), (13, 0.010), (4, 1.0)],
    5: [(8, 0.150), (15, 0.050), (14, 0.010), (20, 0.030), (25, 0.005), (30, 0.005)],
    6: [(16, 0.080), (1, 0.060), (3, 0.050), (2, 0.040), (4, 1.0), (27, 0.003)],
    7: [(9, 0.200), (16, 0.050), (3, 0.030), (2, 0.040), (4, 2.0), (27, 0.003)],
    8: [(17, 0.020), (18, 0.200)],
    9: [(17, 0.020), (18, 0.250)],
    10: [(7, 0.100), (8, 0.060), (21, 0.040), (20, 0.030), (22, 0.010), (13, 0.010)],
    11: [(24, 0.150), (14, 0.010), (22, 0.015), (23, 0.005), (8, 0.050), (7, 0.080)],
    12: [(8, 0.100), (14, 0.005), (20, 0.030), (13, 0.015), (9, 0.040)],
    13: [(5, 0.120), (19, 0.150), (21, 0.050), (20, 0.040), (8, 0.060), (15, 0.030), (30, 0.005)],
    14: [(11, 0.100), (7, 0.100), (12, 0.5), (22, 0.010), (23, 0.005), (8, 0.050)],
    15: [(17, 0.015)],
}

STATUS_LIFECYCLES = {
    "DINE_IN":  ["CREATED", "PAID", "PREPARING", "READY", "COMPLETED"],
    "PICKUP":   ["CREATED", "PAID", "PREPARING", "READY", "PICKED_UP", "COMPLETED"],
    "DELIVERY": ["CREATED", "PAID", "PREPARING", "READY", "DISPATCHED", "COMPLETED"],
}

OPERATION_EVENT_TYPES = [
    "MANUAL_PRICE_OVERRIDE", "KITCHEN_START", "KITCHEN_END",
    "DRIVER_ASSIGNED", "INGREDIENT_SUBSTITUTION", "QUALITY_CHECK_FAILED",
    "MANUAL_DISCOUNT",
]

# =============================================================================
# REDPANDA REST PROXY (pandaproxy on port 8082)
# Batch publishing — groups corrupt records into multi-record REST calls
# =============================================================================
import requests as _requests

# Accumulator: topic -> list of (key, value, error_type, record_details)
_REDPANDA_BATCH: dict[str, list] = {}
_REDPANDA_BATCH_LOCK = asyncio.Lock()
_REDPANDA_BATCH_SIZE = 200  # flush every N records per topic

def _produce_sync(topic: str, key: str, value: str):
    """Synchronous Redpanda REST Proxy publish (called from thread)."""
    import base64
    url = f"{REDPANDA_REST}/topics/{topic}"
    payload = {
        "records": [{
            "key": base64.b64encode(key.encode()).decode(),
            "value": base64.b64encode(value.encode()).decode(),
        }]
    }
    for attempt in range(3):
        try:
            resp = _requests.post(url, json=payload,
                                 headers={"Content-Type": "application/vnd.kafka.binary.v2+json"},
                                 timeout=15)
            if resp.status_code < 400:
                return
            logger.error(f"Redpanda publish failed for {topic}/{key}: {resp.status_code} {resp.text[:200]}")
            return
        except Exception as e:
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))
                continue
            logger.error(f"Redpanda publish failed for {topic}/{key}: {e}")


def _produce_batch_sync(topic: str, records: list):
    """Synchronous batched Redpanda REST Proxy publish."""
    import base64
    url = f"{REDPANDA_REST}/topics/{topic}"
    payload = {"records": []}
    for key, value in records:
        payload["records"].append({
            "key": base64.b64encode(key.encode()).decode(),
            "value": base64.b64encode(value.encode()).decode(),
        })
    for attempt in range(3):
        try:
            resp = _requests.post(url, json=payload,
                                 headers={"Content-Type": "application/vnd.kafka.binary.v2+json"},
                                 timeout=30)
            if resp.status_code < 400:
                return
            logger.error(f"Redpanda batch publish failed for {topic}: {resp.status_code} {resp.text[:200]}")
            return
        except Exception as e:
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
                continue
            logger.error(f"Redpanda batch publish failed for {topic}: {e}")


async def produce_to_redpanda(topic: str, key: str, value: str):
    """Publish a single message to Redpanda via REST Proxy (threaded)."""
    await asyncio.to_thread(_produce_sync, topic, key, value)


async def _queue_corrupt_to_batch(table: str, error_type: str, corrupt: dict,
                                    topic: str, key_field: str):
    """Queue a corrupt record for batched Redpanda publishing. Also logs to manifest."""
    rid = corrupt.get(key_field, str(random_uuid()))
    details = {key_field: str(rid), "corrupted_fields": list(corrupt.keys())}
    ERRORS.record(table, error_type, details)
    value = json.dumps(corrupt, ensure_ascii=False, default=str)
    async with _REDPANDA_BATCH_LOCK:
        _REDPANDA_BATCH.setdefault(topic, []).append((str(rid), value))


async def _flush_redpanda_batch():
    """Flush all accumulated corrupt records to Redpanda as batches."""
    async with _REDPANDA_BATCH_LOCK:
        if not _REDPANDA_BATCH:
            return
        to_send = dict(_REDPANDA_BATCH)
        _REDPANDA_BATCH.clear()

    import concurrent.futures
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = []
        for topic, records in to_send.items():
            futures.append(executor.submit(_produce_batch_sync, topic, records))
        for f in futures:
            try:
                f.result(timeout=60)
            except Exception as e:
                logger.error(f"Redpanda flush failed: {e}")


# Batch accumulator for operation_events (separate from corrupt CDC batch)
_EVENTS_BATCH: list[dict] = []
_EVENTS_BATCH_LOCK = asyncio.Lock()


async def publish_event(event: dict):
    """Queue an operation event for batched Redpanda publish."""
    async with _EVENTS_BATCH_LOCK:
        _EVENTS_BATCH.append(event)


async def _flush_events_batch():
    """Flush accumulated operation_events to Redpanda as a batch."""
    async with _EVENTS_BATCH_LOCK:
        if not _EVENTS_BATCH:
            return
        to_send = _EVENTS_BATCH.copy()
        _EVENTS_BATCH.clear()

    records = []
    for ev in to_send:
        eid = ev.get("event_id", str(random_uuid()))
        value = json.dumps(ev, ensure_ascii=False, default=str)
        records.append((eid, value))

    await asyncio.to_thread(_produce_batch_sync, OPERATION_EVENTS_TOPIC, records)


# =============================================================================
# DATABASE HELPERS
# =============================================================================

async def executemany(conn: AsyncConnection, query: str, rows: list):
    """Execute batch insert via cursor.executemany."""
    async with conn.cursor() as cur:
        await cur.executemany(query, rows)
    await conn.commit()


async def truncate_all(conn: AsyncConnection):
    """Truncate all OLTP tables in FK-safe order."""
    tables = [
        "inventory_movements", "order_reviews", "order_lines",
        "orders", "recipe_ingredients", "menu_items",
        "customer_addresses", "customers", "employees",
        "ingredients", "categories", "cafes",
    ]
    for tbl in tables:
        await conn.execute(f"TRUNCATE TABLE {tbl} CASCADE")
    await conn.commit()
    print("[*] All tables truncated.")


async def seed_reference_data(conn: AsyncConnection):
    """Seed cafes, categories, ingredients, menu_items, recipe_ingredients."""
    cafe_rows = [(i, name, city, f"ул. Ленина, д.{i}") for i, (name, city) in enumerate(CAFE_NAMES, 1)]
    await executemany(conn,
        "INSERT INTO cafes (cafe_id, name, city, address, status) VALUES (%s,%s,%s,%s,'OPEN') "
        "ON CONFLICT (cafe_id) DO NOTHING", cafe_rows)

    cat_rows = [(i, name) for i, name in enumerate(CATEGORY_NAMES, 1)]
    await executemany(conn,
        "INSERT INTO categories (category_id, name) VALUES (%s,%s) ON CONFLICT DO NOTHING", cat_rows)

    await executemany(conn,
        "INSERT INTO ingredients (ingredient_id, name, unit, default_cost_per_unit, default_shelf_life_days) "
        "VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", INGREDIENTS_DATA)

    menu_rows = [(item_id, name, cat, price) for item_id, name, cat, price in MENU_ITEMS_DATA]
    await executemany(conn,
        "INSERT INTO menu_items (item_id, name, category_id, selling_price, is_active) "
        "VALUES (%s,%s,%s,%s,true) ON CONFLICT DO NOTHING", menu_rows)

    recipe_rows = []
    for item_id, ingredients in RECIPE_DATA.items():
        for ing_id, qty in ingredients:
            recipe_rows.append((item_id, ing_id, qty))
    await executemany(conn,
        "INSERT INTO recipe_ingredients (item_id, ingredient_id, qty_per_unit) "
        "VALUES (%s,%s,%s) ON CONFLICT DO NOTHING", recipe_rows)

    print(f"[*] Seeded: {len(CAFE_NAMES)} cafes, {len(CATEGORY_NAMES)} categories, "
          f"{len(INGREDIENTS_DATA)} ingredients, {len(MENU_ITEMS_DATA)} menu items, "
          f"{len(recipe_rows)} recipe links")


async def generate_employees(conn: AsyncConnection, cafe_ids: list) -> tuple:
    """Generate employees distributed across cafes."""
    roles = ["COOK", "WAITER", "COURIER", "ADMIN", "MANAGER"]
    emp_ids = list(range(1, NUM_EMPLOYEES + 1))
    rows = []
    for eid in emp_ids:
        role = random.choice(roles)
        full_name = f"{random.choice(EMPLOYEE_LAST)} {random.choice(EMPLOYEE_FIRST)}"
        hire = (PAST_START - timedelta(days=random.randint(30, 730))).date()
        rows.append((eid, full_name, role, random.choice(cafe_ids), "ACTIVE", hire))

    await executemany(conn,
        "INSERT INTO employees (employee_id, full_name, role, cafe_id, status, hire_date) "
        "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", rows)

    waiter_ids = [eid for eid, (_, _, r, _, _, _) in zip(emp_ids, rows) if r == "WAITER"]
    courier_ids = [eid for eid, (_, _, r, _, _, _) in zip(emp_ids, rows) if r == "COURIER"]
    mgr_ids = [eid for eid, (_, _, r, _, _, _) in zip(emp_ids, rows) if r in ("ADMIN", "MANAGER")]

    if not waiter_ids:
        waiter_ids = emp_ids[:10]
    if not courier_ids:
        courier_ids = emp_ids[-5:]

    print(f"[*] Seeded {NUM_EMPLOYEES} employees ({len(waiter_ids)} waiters, "
          f"{len(courier_ids)} couriers)")

    return emp_ids, waiter_ids, courier_ids, mgr_ids


async def generate_customers_and_addresses(conn: AsyncConnection) -> tuple:
    """Generate customers and their addresses."""
    customer_ids = [str(random_uuid()) for _ in range(NUM_CUSTOMERS)]
    names = ["Александр", "Екатерина", "Михаил", "Анастасия", "Николай", "Татьяна",
             "Владимир", "Ирина", "Константин", "Светлана", "Роман", "Дарья",
             "Евгений", "Марина", "Артур", "Кристина", "Виктор", "Алиса",
             "Георгий", "Вероника"]
    last_names = ["Смирнов", "Иванова", "Кузнецов", "Попова", "Васильев",
                  "Петрова", "Соколов", "Михайлова", "Новиков", "Фёдорова"]
    tiers = ["GUEST", "BRONZE", "SILVER", "GOLD"]
    tier_weights = [0.50, 0.25, 0.15, 0.10]
    streets = ["ул. Тверская", "ул. Арбат", "пр. Мира", "ул. Пушкина",
               "ул. Гагарина", "Ленинский пр.", "ул. Садовая", "наб. Фонтанки",
               "Кутузовский пр.", "ул. Большая Дмитровка"]

    customer_rows = []
    address_rows = []
    cust_addr_map = {}

    for i, cid in enumerate(customer_ids):
        name = f"{random.choice(last_names)} {random.choice(names)}"
        email = f"cust{i:04d}@example.com"
        phone = f"+7{random.randint(900,999)}{random.randint(1000000,9999999)}"
        tier = random.choices(tiers, weights=tier_weights)[0]
        created = PAST_START - timedelta(days=random.randint(0, 365))
        customer_rows.append((cid, name, email, phone, tier, created, created))

        num_addrs = random.choices([1, 2, 3], weights=[0.5, 0.35, 0.15])[0]
        addr_list = []
        for j in range(num_addrs):
            aid = str(random_uuid())
            addr_text = f"{random.choice(streets)}, д.{random.randint(1,150)}"
            if j > 0:
                addr_text += f", кв.{random.randint(1,200)}"
            address_rows.append((aid, cid, addr_text, j == 0, created))
            addr_list.append(aid)
        cust_addr_map[cid] = addr_list

    await executemany(conn,
        "INSERT INTO customers (customer_id, name, email, phone, loyalty_tier, created_at, updated_at) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", customer_rows)
    await executemany(conn,
        "INSERT INTO customer_addresses (address_id, customer_id, address_text, is_default, created_at) "
        "VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", address_rows)

    print(f"[*] Seeded {NUM_CUSTOMERS} customers, {len(address_rows)} addresses")
    return customer_ids, cust_addr_map


# =============================================================================
# ORDER & LINE GENERATION
# =============================================================================

def build_status_sequence(order_type: str, created_at: datetime) -> list:
    """Build a clean status sequence (no errors)."""
    lifecycle = STATUS_LIFECYCLES[order_type]
    sequence = []
    current_time = created_at

    for i, status in enumerate(lifecycle):
        if i == 0:
            sequence.append((status, current_time))
            continue

        delay_minutes = {
            "PAID": random.randint(1, 8),
            "PREPARING": random.randint(5, 25),
            "READY": random.randint(0, 5),
            "DISPATCHED": random.randint(30, 60),  # 30-60 min for delivery dispatch
            "COMPLETED": random.randint(10, 40),
            "PICKED_UP": random.randint(0, 2),
        }.get(status, random.randint(1, 5))

        current_time += timedelta(minutes=delay_minutes)
        sequence.append((status, current_time))

    return sequence


def corrupt_order_for_redpanda(clean: tuple) -> dict:
    """Build a corrupted CDC-like order record for Redpanda injection.
    clean = (oid, cafe, cid, aid, otype, status, created_at, updated_at, waiter, driver, est, act)"""
    oid, cafe, cid, aid, otype, status, created_at, updated_at, waiter, driver, est, act = clean
    error_type = pick_error_type("orders")
    corrupt = {
        "order_id": str(oid),
        "cafe_id": cafe,
        "customer_id": str(cid),
        "address_id": str(aid) if aid else None,
        "order_type": otype,
        "status": status,
        "created_at": created_at.isoformat(),
        "updated_at": updated_at.isoformat(),
        "waiter_id": waiter,
        "driver_id": driver,
        "estimated_delivery_time": est.isoformat() if est else None,
        "actual_delivery_time": act.isoformat() if act else None,
    }
    if error_type == "NULL_VALUE":
        field = random.choice(["order_id", "cafe_id", "customer_id", "created_at"])
        corrupt[field] = None
    elif error_type == "INVALID_TRANSITION":
        all_statuses = list(VALID_TRANSITIONS.keys())
        corrupt["status"] = random.choice(all_statuses)
    elif error_type == "FUTURE_TIMESTAMP":
        corrupt["created_at"] = (FUTURE_THRESHOLD + timedelta(days=random.randint(30, 730))).isoformat()
    elif error_type == "DUPLICATE_PK":
        # PK is already set — the duplicate is the whole point
        pass
    return corrupt, error_type


def corrupt_order_line_for_redpanda(clean: tuple) -> dict:
    """Build a corrupted CDC-like order_line record for Redpanda injection.
    clean = (lid, oid, item_id, base_price, discount, qty, created_at)"""
    lid, oid, item_id, base_price, discount, qty, created_at = clean
    error_type = pick_error_type("order_lines")
    corrupt = {
        "line_id": str(lid),
        "order_id": str(oid),
        "item_id": item_id,
        "base_price": base_price,
        "discount_pct": discount,
        "quantity": qty,
        "created_at": created_at.isoformat(),
    }
    if error_type == "NULL_VALUE":
        field = random.choice(["line_id", "order_id", "item_id", "quantity"])
        corrupt[field] = None
    elif error_type == "NEGATIVE_PRICE":
        corrupt["base_price"] = -abs(float(base_price)) if float(base_price) != 0 else -random.uniform(1, 500)
    elif error_type == "FUTURE_TIMESTAMP":
        corrupt["created_at"] = (FUTURE_THRESHOLD + timedelta(days=random.randint(30, 730))).isoformat()
    elif error_type == "DUPLICATE_PK":
        pass
    return corrupt, error_type


async def _flush_cdc_updates(conn: AsyncConnection, pending_updates: list):
    """Execute sequential UPDATEs to generate Debezium CDC events for status transitions."""
    if not pending_updates:
        return
    update_query = (
        "UPDATE orders SET status = %s, updated_at = %s, "
        "actual_delivery_time = %s WHERE order_id = %s"
    )
    await executemany(conn, update_query,
        [(status, ts, ad, oid) for status, ts, ad, oid in pending_updates])


async def generate_orders_and_lines(
    conn: AsyncConnection,
    customer_ids: list,
    cust_addr_map: dict,
    waiter_ids: list,
    courier_ids: list,
    cafe_ids: list,
) -> tuple:
    """Generate 10,000 orders with ~30,000 order lines.
    Clean data → PG. At 5% rate, corrupt copies → Redpanda CDC topics.
    Returns (order_ids, line_ids, order_statuses) where order_statuses maps oid→final_status."""

    order_types = ["DINE_IN", "PICKUP", "DELIVERY"]
    type_weights = [0.30, 0.20, 0.50]  # 50% DELIVERY for dispatched orders
    menu_ids = [m[0] for m in MENU_ITEMS_DATA]

    order_ids = []
    line_ids = []
    order_statuses = {}  # oid → final_status for review filtering

    orders_batch = []
    lines_batch = []
    events_batch = []
    pending_updates = []  # (status, updated_at, actual_delivery, order_id) for CDC transitions
    BATCH_SIZE = 500

    for idx in range(NUM_ORDERS):
        oid = str(random_uuid())
        order_ids.append(oid)
        otype = random.choices(order_types, weights=type_weights)[0]
        cid = random.choice(customer_ids)
        aa = cust_addr_map.get(cid, [])
        aid = random.choice(aa) if aa else None
        cafe = random.choice(cafe_ids)

        waiter = random.choice(waiter_ids) if otype in ("DINE_IN", "PICKUP") else None
        driver = random.choice(courier_ids) if otype == "DELIVERY" else None

        created_at = PAST_START + timedelta(
            seconds=random.randint(0, int((NOW - PAST_START).total_seconds())))

        est_delivery = None
        if otype == "DELIVERY":
            est_delivery = created_at + timedelta(minutes=random.randint(25, 60))

        status_seq = build_status_sequence(otype, created_at)

        # 10% of DELIVERY orders stop at DISPATCHED (5% of all orders)
        if otype == "DELIVERY" and random.random() < 0.10:
            for i, (st, _) in enumerate(status_seq):
                if st == "DISPATCHED":
                    status_seq = status_seq[:i+1]
                    break

        # Track final status for review filtering
        order_statuses[oid] = status_seq[-1][0]

        # INSERT with CREATED (first status) — sequential UPDATEs follow for CDC
        current_status = status_seq[0][0]  # Always CREATED
        updated_at = status_seq[0][1]

        actual_delivery = None

        clean_order = (oid, cafe, cid, aid, otype, current_status,
                       created_at, updated_at, waiter, driver, est_delivery, actual_delivery)
        orders_batch.append(clean_order)

        # Queue UPDATEs for each status transition after CREATED
        # Extract dispatch_time for safety clamp
        dispatch_ts = None
        for st, dt in status_seq[1:]:
            if otype == "DELIVERY" and st == "DISPATCHED":
                dispatch_ts = dt
                break

        for status, ts in status_seq[1:]:
            ad = None
            if otype == "DELIVERY" and status == "COMPLETED":
                # Safety clamp: ensure actual_delivery >= dispatch + 10min
                if dispatch_ts is not None:
                    min_completed = dispatch_ts + timedelta(minutes=10)
                    if ts < min_completed:
                        ts = min_completed
                ad = ts
            pending_updates.append((status, ts.isoformat(), ad, oid))

        # 5% error chance → corrupt copy to Redpanda
        if should_inject():
            corrupt, etype = corrupt_order_for_redpanda(clean_order)
            await publish_corrupt_order(corrupt, etype)

        # 1-6 lines per order
        num_lines = random.choices([1, 2, 3, 4, 5, 6],
                                   weights=[0.05, 0.15, 0.35, 0.25, 0.15, 0.05])[0]
        for _ in range(num_lines):
            lid = str(random_uuid())
            line_ids.append(lid)
            item_id = random.choice(menu_ids)
            base_price = float(next(m[3] for m in MENU_ITEMS_DATA if m[0] == item_id))

            discount = round(random.choices(
                [0, 5, 10, 15, 20, 25],
                weights=[0.5, 0.15, 0.15, 0.1, 0.05, 0.05])[0], 2)

            qty = random.randint(1, 4)
            line_created = created_at

            clean_line = (lid, oid, item_id, base_price, discount, qty, line_created)
            lines_batch.append(clean_line)

            # 5% error chance → corrupt copy to Redpanda
            if should_inject():
                corrupt, etype = corrupt_order_line_for_redpanda(clean_line)
                await publish_corrupt_order_line(corrupt, etype)

        # Operation events
        ready_ts = None
        for st, ts in status_seq:
            if st == "PREPARING":
                events_batch.append({
                    "event_id": str(random_uuid()),
                    "entity_type": "ORDER", "event_type": "KITCHEN_START",
                    "entity_id": oid, "employee_id": random.choice(waiter_ids),
                    "occurred_at": ts.isoformat(),
                    "is_manual_override": False,
                    "details": {"cafe_id": cafe, "order_type": otype},
                })
            elif st == "READY":
                ready_ts = ts
                events_batch.append({
                    "event_id": str(random_uuid()),
                    "entity_type": "ORDER", "event_type": "KITCHEN_END",
                    "entity_id": oid, "employee_id": random.choice(waiter_ids),
                    "occurred_at": ts.isoformat(),
                    "is_manual_override": False,
                    "details": {"cafe_id": cafe},
                })

        if otype == "DELIVERY" and driver:
            events_batch.append({
                "event_id": str(random_uuid()),
                "entity_type": "ORDER", "event_type": "DRIVER_ASSIGNED",
                "entity_id": oid, "employee_id": driver,
                "occurred_at": created_at.isoformat(),
                "is_manual_override": False,
                "details": {"cafe_id": cafe},
            })

        # Flush batches
        if len(orders_batch) >= BATCH_SIZE:
            await _flush_redpanda_batch()
            await executemany(conn,
                "INSERT INTO orders (order_id, cafe_id, customer_id, address_id, "
                "order_type, status, created_at, updated_at, waiter_id, driver_id, "
                "estimated_delivery_time, actual_delivery_time) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                orders_batch)
            await conn.commit()
            orders_batch.clear()
            # Flush CDC status-transition UPDATEs so Debezium captures all statuses
            await _flush_cdc_updates(conn, pending_updates)
            pending_updates.clear()

        if len(lines_batch) >= BATCH_SIZE * 3:
            if orders_batch:
                await _flush_redpanda_batch()
                await executemany(conn,
                    "INSERT INTO orders (order_id, cafe_id, customer_id, address_id, "
                    "order_type, status, created_at, updated_at, waiter_id, driver_id, "
                    "estimated_delivery_time, actual_delivery_time) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    orders_batch)
                await conn.commit()
                orders_batch.clear()
                await _flush_cdc_updates(conn, pending_updates)
                pending_updates.clear()
            await executemany(conn,
                "INSERT INTO order_lines (line_id, order_id, item_id, base_price, "
                "discount_pct, quantity, created_at) VALUES (%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING", lines_batch)
            await conn.commit()
            lines_batch.clear()

        if len(events_batch) >= BATCH_SIZE:
            records = []
            for ev in events_batch:
                eid = ev.get("event_id", str(random_uuid()))
                records.append((eid, json.dumps(ev, ensure_ascii=False, default=str)))
            await asyncio.to_thread(_produce_batch_sync, OPERATION_EVENTS_TOPIC, records)
            events_batch.clear()

        if (idx + 1) % 1000 == 0:
            print(f"  ... {idx + 1}/{NUM_ORDERS} orders generated")

    # Flush remaining corrupt tasks
    await _flush_redpanda_batch()

    # Flush remaining clean records
    if orders_batch:
        await executemany(conn,
            "INSERT INTO orders (order_id, cafe_id, customer_id, address_id, "
            "order_type, status, created_at, updated_at, waiter_id, driver_id, "
            "estimated_delivery_time, actual_delivery_time) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            orders_batch)
    # Flush remaining CDC status-transition UPDATEs
    await _flush_cdc_updates(conn, pending_updates)
    if lines_batch:
        await executemany(conn,
            "INSERT INTO order_lines (line_id, order_id, item_id, base_price, "
            "discount_pct, quantity, created_at) VALUES (%s,%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING", lines_batch)

    records = []
    for ev in events_batch:
        eid = ev.get("event_id", str(random_uuid()))
        records.append((eid, json.dumps(ev, ensure_ascii=False, default=str)))
    if records:
        await asyncio.to_thread(_produce_batch_sync, OPERATION_EVENTS_TOPIC, records)

    # Duplicate PK injection: publish DUPLICATE_PK errors to Redpanda
    dup_count = max(1, int(NUM_ORDERS * 0.005))
    for _ in range(dup_count):
        victim_id = random.choice(order_ids)
        corrupt = {"order_id": str(victim_id),
                   "cafe_id": random.choice(cafe_ids),
                   "customer_id": str(random.choice(customer_ids)),
                   "order_type": random.choice(order_types),
                   "status": "CREATED",
                   "created_at": (PAST_START + timedelta(days=random.randint(0, 180))).isoformat(),
                   "updated_at": (PAST_START + timedelta(days=random.randint(0, 180))).isoformat()}
        await publish_corrupt_order(corrupt, "DUPLICATE_PK")

    print(f"[*] Generated {NUM_ORDERS} orders, {len(line_ids)} order lines, "
          f"~{len(events_batch)} Redpanda events (+{dup_count} dupe attempts)")
    logger.info(f"Generated {NUM_ORDERS} orders, {len(line_ids)} lines")

    return order_ids, line_ids, order_statuses


# =============================================================================
# REVIEWS
# =============================================================================

async def generate_reviews(conn: AsyncConnection, order_ids: list, emp_ids: list, waiter_ids: list,
                           order_statuses: dict):
    """Generate 1,000 reviews — only for orders with final status COMPLETED or PICKED_UP."""
    completed_orders = [oid for oid in order_ids
                        if order_statuses.get(oid) in ('COMPLETED', 'PICKED_UP')]
    reviewed = random.sample(completed_orders, min(NUM_REVIEWS, len(completed_orders)))
    comments_pool = [
        "Отлично!", "Всё понравилось, спасибо!", "Долго ждали, но еда вкусная.",
        "Блюдо было холодным.", "Лучший сервис!", "Неплохо, но можно лучше.",
        "Очень вкусно, вернёмся ещё!", "Не хватило соли.", "Порция маленькая.",
        "Заказ перепутали.", "Быстро и вкусно!", "Идеально!", "Ужасное обслуживание.",
    ]
    reviews = []
    for oid in reviewed:
        rid = str(random_uuid())
        emp = random.choice(emp_ids)
        rating = random.choices([1, 2, 3, 4, 5], weights=[0.05, 0.08, 0.12, 0.30, 0.45])[0]
        comment = random.choice(comments_pool) if random.random() < 0.7 else None
        created_at = PAST_START + timedelta(days=random.randint(0, 180))

        clean_review = (rid, oid, emp, rating, comment, created_at)
        reviews.append(clean_review)

        # 5% error chance → corrupt copy to Redpanda
        if should_inject():
            etype = pick_error_type("order_reviews")
            corrupt = {
                "review_id": rid,
                "order_id": oid,
                "employee_id": emp,
                "rating": None if etype == "NULL_VALUE" else rating,
                "comment": comment,
                "created_at": (FUTURE_THRESHOLD + timedelta(days=random.randint(30, 730))).isoformat() if etype == "FUTURE_TIMESTAMP" else created_at.isoformat(),
            }
            await publish_corrupt_review(corrupt, etype)

    await executemany(conn,
        "INSERT INTO order_reviews (review_id, order_id, employee_id, rating, comment, created_at) "
        "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", reviews)
    print(f"[*] Generated {len(reviews)} reviews")


# =============================================================================
# INVENTORY MOVEMENTS
# =============================================================================

async def generate_inventory_movements(
    conn: AsyncConnection,
    cafe_ids: list,
    ingredient_ids: list,
    line_ids: list,
    
):
    """Generate inventory movements with deliberate positive balance for some pairs."""
    movements = []
    events_batch = []
    mtypes = ["RECEIPT", "USAGE", "WASTE", "ADJUSTMENT"]

    # Ingredients with short shelf_life (≤5 days); need more RECEIPT to avoid zero balance
    PERISHABLE_IDS = {5, 6, 11, 12, 24, 25}  # beef, chicken, salmon, avocado, shrimp, basil

    # --- Change 1: Initial RECEIPT (100 units) for every (cafe, ingredient) pair ---
    for cafe in cafe_ids:
        for ing in ingredient_ids:
            created_at = PAST_START + timedelta(days=random.randint(0, 7))
            exp_date = (created_at + timedelta(days=random.randint(7, 180))).date()
            ref_id = f"INV-INIT-{cafe}-{ing}"
            movements.append((cafe, ing, "RECEIPT", 100.0, None, exp_date, ref_id, created_at))

    # --- Change 2: Safety stock (50 units) for ~20% of (cafe, ingredient) pairs ---
    for cafe in cafe_ids:
        for ing in ingredient_ids:
            if random.random() < 0.20:
                created_at = PAST_START + timedelta(days=random.randint(7, 14))
                exp_date = (created_at + timedelta(days=random.randint(7, 180))).date()
                ref_id = f"INV-SAFETY-{cafe}-{ing}"
                movements.append((cafe, ing, "RECEIPT", 50.0, None, exp_date, ref_id, created_at))

    # --- Change 3: Perishable ingredients get higher RECEIPT probability ---
    for _ in range(NUM_INVENTORY_MOVEMENTS):
        cafe = random.choice(cafe_ids)
        ing = random.choice(ingredient_ids)

        if ing in PERISHABLE_IDS:
            mt_weights = [0.50, 0.30, 0.10, 0.10]  # More RECEIPT for perishables
        else:
            mt_weights = [0.25, 0.45, 0.15, 0.15]  # Standard weights

        mtype = random.choices(mtypes, weights=mt_weights)[0]

        created_at = PAST_START + timedelta(days=random.randint(0, 180))

        if mtype == "USAGE":
            qty = round(random.uniform(0.1, 5.0), 4)
            oline = random.choice(line_ids) if line_ids else None
        elif mtype == "RECEIPT":
            qty = round(random.uniform(5.0, 100.0), 4)
            oline = None
        elif mtype == "WASTE":
            qty = round(random.uniform(0.05, 3.0), 4)
            oline = None
        else:
            qty = round(random.uniform(-5.0, 5.0), 4)
            oline = None

        if qty == 0:
            qty = 0.0001

        exp_date = None
        if mtype == "RECEIPT":
            exp_date = (created_at + timedelta(days=random.randint(7, 180))).date()

        ref_id = f"INV-{random.randint(100000, 999999)}" if mtype in ("RECEIPT", "ADJUSTMENT") else None

        movements.append((cafe, ing, mtype, qty, oline, exp_date, ref_id, created_at))

        if mtype in ("WASTE", "ADJUSTMENT"):
            events_batch.append({
                "event_id": str(random_uuid()),
                "entity_type": "INVENTORY",
                "event_type": f"{mtype}_MANUAL",
                "entity_id": str(ing),
                "employee_id": random.choice([1, 2, 3, 4, 5]),
                "occurred_at": created_at.isoformat(),
                "is_manual_override": mtype == "ADJUSTMENT",
                "details": {"cafe_id": cafe, "ingredient_id": ing, "quantity": qty, "reference_id": ref_id},
            })

    await executemany(conn,
        "INSERT INTO inventory_movements (cafe_id, ingredient_id, movement_type, quantity, "
        "order_line_id, expiration_date, reference_id, created_at) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", movements)

    records = []
    for ev in events_batch:
        eid = ev.get("event_id", str(random_uuid()))
        records.append((eid, json.dumps(ev, ensure_ascii=False, default=str)))
    if records:
        await asyncio.to_thread(_produce_batch_sync, OPERATION_EVENTS_TOPIC, records)

    print(f"[*] Generated {len(movements)} inventory movements "
          f"({NUM_INVENTORY_MOVEMENTS} random + initial/safety stock), "
          f"{len(events_batch)} Redpanda inventory events")


# =============================================================================
# ADDITIONAL OPERATION EVENTS
# =============================================================================

async def publish_extra_operation_events( emp_ids: list, cafe_ids: list):
    """Publish synthetic operation_events directly to Redpanda."""
    events = []
    for _ in range(500):
        etype = random.choice(OPERATION_EVENT_TYPES)
        events.append({
            "event_id": str(random_uuid()),
            "entity_type": "MENU_ITEM" if etype == "MANUAL_PRICE_OVERRIDE" else "ORDER",
            "event_type": etype,
            "entity_id": str(random.randint(1, NUM_MENU_ITEMS)),
            "employee_id": random.choice(emp_ids),
            "occurred_at": (PAST_START + timedelta(days=random.randint(0, 180))).isoformat(),
            "is_manual_override": etype in ("MANUAL_PRICE_OVERRIDE", "MANUAL_DISCOUNT", "INGREDIENT_SUBSTITUTION"),
            "details": {
                "cafe_id": random.choice(cafe_ids),
                "old_value": round(random.uniform(100, 2000), 2),
                "new_value": round(random.uniform(100, 2000), 2),
            },
        })

    records = []
    for ev in events:
        eid = ev.get("event_id", str(random_uuid()))
        records.append((eid, json.dumps(ev, ensure_ascii=False, default=str)))
    await asyncio.to_thread(_produce_batch_sync, OPERATION_EVENTS_TOPIC, records)
    print(f"[*] Published {len(events)} additional operation events")


# =============================================================================
# MAIN
# =============================================================================

async def main(clear: bool = True, seed: int = 42):
    random.seed(seed)
    print(f"[*] Hermes Restaurant DW — Data Generator")
    print(f"    Seed: {seed} | Error Rate: {ERROR_RATE*100:.0f}% | Orders: {NUM_ORDERS}")

    # Postgres pool
    pool = AsyncConnectionPool(PG_CONNINFO, min_size=2, max_size=10, open=False)
    await pool.open()
    print("[*] Connected to PostgreSQL")

    # Kafka

    start = time.time()

    async with pool.connection() as conn:
        # Phase 0: Clear
        if clear:
            await truncate_all(conn)

        # Phase 1: Reference data
        await seed_reference_data(conn)
        cafe_ids = list(range(1, NUM_CAFES + 1))
        ingredient_ids = [i[0] for i in INGREDIENTS_DATA]

        emp_ids, waiter_ids, courier_ids, mgr_ids = await generate_employees(conn, cafe_ids)
        all_emp_ids = emp_ids

        # Phase 2: Customers
        customer_ids, cust_addr_map = await generate_customers_and_addresses(conn)

        # Phase 3: Orders + lines
        print(f"[*] Generating {NUM_ORDERS} orders with lines...")
        order_ids, line_ids, order_statuses = await generate_orders_and_lines(
            conn, customer_ids, cust_addr_map, waiter_ids, courier_ids, cafe_ids)

        # Phase 4: Reviews
        await generate_reviews(conn, order_ids, all_emp_ids, waiter_ids, order_statuses)

        # Phase 5: Inventory
        print(f"[*] Generating {NUM_INVENTORY_MOVEMENTS} inventory movements...")
        await generate_inventory_movements(conn, cafe_ids, ingredient_ids, line_ids)

    # Phase 6: Extra operation events (no DB needed)
    await publish_extra_operation_events(emp_ids, cafe_ids)

    # Final flush of any remaining corrupt records to Redpanda
    await _flush_redpanda_batch()

    await pool.close()

    elapsed = time.time() - start
    summary = ERRORS.summary()
    total_records = NUM_ORDERS + len(line_ids) + NUM_REVIEWS + NUM_INVENTORY_MOVEMENTS
    summary["error_percentage"] = f"{summary['total_errors_injected'] / max(total_records, 1) * 100:.1f}%"

    print(f"\n{'='*60}")
    print(f"  Generation complete in {elapsed:.1f}s")
    print(f"  Error Injection Summary:")
    print(f"    Total errors injected: {summary['total_errors_injected']}")
    for k, v in summary["breakdown"].items():
        print(f"      {k}: {v}")
    print(f"    Error rate: {summary['error_percentage']}")
    print(f"{'='*60}")
    logger.info(f"Error injection: {ERRORS.total()} errors")

    manifest_path = "error_manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump({
            "summary": summary,
            "records": ERRORS.records[:500],
            "total_records": len(ERRORS.records),
        }, f, ensure_ascii=False, indent=2)
    print(f"[*] Error manifest saved to {manifest_path}")


if __name__ == "__main__":
    clear = "--no-clear" not in sys.argv
    seed = 42
    for i, arg in enumerate(sys.argv):
        if arg == "--seed" and i + 1 < len(sys.argv):
            seed = int(sys.argv[i + 1])

    loop_factory = None
    if sys.platform == "win32":
        loop_factory = lambda: asyncio.SelectorEventLoop(selectors.SelectSelector())

    asyncio.run(main(clear=clear, seed=seed), loop_factory=loop_factory)
