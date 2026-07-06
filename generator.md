# Документация генератора данных (generator.py)

## 1. Обзор

`generator.py` — асинхронный генератор синтетических данных для проекта **Hermes Restaurant DW**. Он эмулирует работу сети из 10 ресторанов, создавая реалистичные OLTP-транзакции за 6 месяцев и публикуя их в PostgreSQL. Параллельно генерируются Debezium-совместимые CDC-события и operation events в Redpanda (Kafka).

### Зачем нужен генератор

- Наполняет PostgreSQL таблицами с реалистичными связями, распределениями и временными метками.
- Обеспечивает воспроизводимость (детерминированный `random` seed).
- Внедряет 5% ошибочных записей (error injection) для тестирования ETL-пайплайнов на устойчивость.
- Генерирует CDC-события через последовательные `INSERT` + `UPDATE`, имитируя реальный Debezium-поток.
- Публикует operation events напрямую в Redpanda (Event Sourcing).

### Ключевые возможности

| Возможность | Описание |
|---|---|
| **Deterministic UUID** | Все UUID генерируются через `random_uuid()` на базе глобального seed — повторяемость при фиксированном `--seed`. |
| **Error Injection (5%)** | 5% записей содержат преднамеренные ошибки: `NULL_VALUE`, `DUPLICATE_PK`, `FUTURE_TIMESTAMP`, `NEGATIVE_PRICE`, `INVALID_TRANSITION`. |
| **CDC Events** | Чистые данные → PostgreSQL. 5% испорченных копий → Redpanda (CDC-топики). |
| **Full Order Lifecycle** | Каждый заказ проходит полный жизненный цикл статусов с `INSERT` + последовательными `UPDATE`. |
| **Async + Batching** | `asyncio` + `psycopg` async pool + пакетная запись (batch size 500). |
| **Operation Events** | `KITCHEN_START`, `KITCHEN_END`, `DRIVER_ASSIGNED`, `MANUAL_PRICE_OVERRIDE` и др. — напрямую в Redpanda. |

---

## 2. Архитектура

### 2.1. Основные компоненты

```
┌──────────────────────────────────────────────────────────────────┐
│                        main(clear, seed)                         │
│                              │                                   │
│    ┌─────────────────────────┼──────────────────────────────┐    │
│    │                         │                              │    │
│    ▼                         ▼                              ▼    │
│ Phase 1-2                Phase 3                        Phase 4-5│
│ Reference Data        Orders + Lines                  Reviews    │
│ (cafes, categories,   (10,000 orders,               + Inventory  │
│  ingredients, menu,     ~34,500 lines,             Movements    │
│  employees, customers)  operation events)          (5,000 mov.)  │
│                                                       │         │
│                                              Phase 6: Extra      │
│                                              Operation Events   │
│                                              (500 events)       │
└──────────────────────────────────────────────────────────────────┘
```

### 2.2. Поток данных

```
                  ┌─────────────┐
                  │ generator.py │
                  └──────┬──────┘
                         │
          ┌──────────────┼──────────────┐
          │              │              │
          ▼              ▼              ▼
   ┌────────────┐ ┌────────────┐ ┌──────────────┐
   │ PostgreSQL │ │  Redpanda   │ │   Файловая   │
   │  (OLTP)    │ │  (Kafka)    │ │   система    │
   │            │ │             │ │              │
   │ • cafes    │ │ CDC topics: │ │ generator.log│
   │ • orders   │ │ oltp.public │ │ error_       │
   │ • lines    │ │   .orders   │ │ manifest.json│
   │ • reviews  │ │   .order_   │ │              │
   │ • inventory│ │   lines     │ │              │
   │ • ...      │ │   .order_   │ │              │
   └────────────┘ │   reviews   │ └──────────────┘
                  │             │
                  │ operation_  │
                  │ events topic│
                  └─────────────┘
```

**Ключевой принцип**: чистые (корректные) записи → PostgreSQL; 5% копий с ошибками → Redpanda CDC-топики. Operation events всегда идут в Redpanda.

### 2.3. Функции и их ответственность

| Функция | Назначение |
|---|---|
| `seed_reference_data()` | Заполняет справочники: cafes, categories, ingredients, menu_items, recipe_ingredients |
| `generate_employees()` | 50 сотрудников (COOK/WAITER/COURIER/ADMIN/MANAGER), распределённых по кафе |
| `generate_customers_and_addresses()` | 800 клиентов + ~1,100 адресов с loyalty tiers (GUEST/BRONZE/SILVER/GOLD) |
| `generate_orders_and_lines()` | 10,000 заказов + ~34,500 позиций. Сборка: INSERT с CREATED + UPDATE для каждого перехода статуса |
| `generate_reviews()` | 1,000 отзывов — только для завершённых заказов (COMPLETED/PICKED_UP) |
| `generate_inventory_movements()` | ~8,500 движений инвентаря: 3,000 начальных RECEIPT + 600 safety stock + 5,000 случайных |
| `publish_extra_operation_events()` | 500 дополнительных operation events (MANUAL_PRICE_OVERRIDE, INGREDIENT_SUBSTITUTION и др.) |

### 2.4. Связи таблиц

```
cafes (10) ──────────────┐
categories (5)           │
ingredients (30)         │
menu_items (15) ─────────┤
recipe_ingredients ──────┤
employees (50) ──────────┤
customers (800) ─────────┤
customer_addresses (~1100)┤
                          │
         ┌────────────────┘
         ▼
     orders (10,000)
         │
         ├── order_lines (~34,500)
         ├── order_reviews (1,000)
         └── inventory_movements (~8,500)
```

---

## 3. Логика генерации данных

### 3.1. Заказы (Orders)

**10,000 заказов** с полным жизненным циклом. Распределение типов:

| Тип заказа | Доля | Жизненный цикл |
|---|---|---|
| `DELIVERY` | 50% | CREATED → PAID → PREPARING → READY → DISPATCHED → COMPLETED |
| `DINE_IN` | 30% | CREATED → PAID → PREPARING → READY → COMPLETED |
| `PICKUP` | 20% | CREATED → PAID → PREPARING → READY → PICKED_UP → COMPLETED |

**Особенности**:
- 10% DELIVERY-заказов обрываются на статусе DISPATCHED (эмуляция "зависшей" доставки).
- Для DELIVERY: `estimated_delivery_time` = `created_at` + 25–60 мин.
- `actual_delivery_time` = момент перехода в COMPLETED (с защитным clamp: ≥ dispatch_time + 10 мин).
- Каждый заказ получает `waiter_id` (DINE_IN/PICKUP) и `driver_id` (DELIVERY).
- **CDC-механизм**: заказ вставляется как `INSERT ... status='CREATED'`, затем выполняются последовательные `UPDATE` для каждого перехода статуса. Debezium захватывает каждое изменение как отдельное CDC-событие.

**Временные задержки между статусами:**

| Переход | Задержка (мин) |
|---|---|
| CREATED → PAID | 1–8 |
| PAID → PREPARING | 5–25 |
| PREPARING → READY | 0–5 |
| READY → DISPATCHED | 30–60 |
| DISPATCHED → COMPLETED | 10–40 |
| READY → PICKED_UP | 0–2 |

#### Safety Clamp для DELIVERY

Для DELIVERY-заказов применяется **защитный clamp** при вычислении `actual_delivery_time`. Когда заказ переходит в статус `COMPLETED`, его временная метка должна быть не ранее чем `dispatch_time + 10 минут`. Если расчётное время перехода оказывается меньше этого порога, оно принудительно сдвигается:

```python
# Safety clamp: ensure actual_delivery >= dispatch + 10min
if dispatch_ts is not None:
    min_completed = dispatch_ts + timedelta(minutes=10)
    if ts < min_completed:
        ts = min_completed
```


`actual_delivery_time` всегда ≥ `dispatch_time + 10 мин` — исключаются физически невозможные мгновенные доставки.
Для 10% DISPATCHED-заказов (оборванных до COMPLETED) clamp не применяется — `actual_delivery_time` остаётся `NULL`.
Clamp работает на этапе генерации UPDATE-событий (строки 712–729 в `generator.py`), до записи в PostgreSQL — Debezium захватывает уже откорректированные значения.

### 3.2. Позиции заказа (Order Lines)

Каждый заказ содержит **1–6 позиций** (распределение: 5%/15%/35%/25%/15%/5%). Всего ~34,500 позиций.

- `item_id` — случайный выбор из 15 блюд меню.
- `base_price` — из меню (180–2,200 руб.).
- `discount_pct` — 0/5/10/15/20/25% (50% без скидки).
- `quantity` — 1–4.

### 3.3. Движения инвентаря (Inventory Movements)

**Три слоя движений**:

1. **Начальный RECEIPT** — 100 единиц для каждой пары (cafe × ingredient). Всего 10 × 30 = 3,000 записей.
2. **Safety stock** — 50 единиц для ~20% случайных пар (дополнительный буфер). ~600 записей.
3. **Случайные движения** — 5,000 записей с типами:

| Тип | Стандартные веса | Веса для скоропортящихся |
|---|---|---|
| RECEIPT | 25% | 50% |
| USAGE | 45% | 30% |
| WASTE | 15% | 10% |
| ADJUSTMENT | 15% | 10% |

**Скоропортящиеся ингредиенты** (shelf_life ≤ 5 дней): говядина, курица, лосось, авокадо, креветки, базилик — получают повышенную частоту RECEIPT, чтобы избежать нулевого баланса.

### 3.4. Отзывы (Reviews)

**1,000 отзывов** — только для заказов с финальным статусом `COMPLETED` или `PICKED_UP`.
- Рейтинг: 1–5 (распределение: 5%/8%/12%/30%/45%).
- 70% отзывов содержат текстовый комментарий (из пула 13 фраз).
- 5% отзывов получают инжектированную ошибку.

### 3.5. Operation Events

Генерируются на двух этапах:
1. **В процессе генерации заказов**: `KITCHEN_START`, `KITCHEN_END`, `DRIVER_ASSIGNED` (~30,000 событий).
2. **Отдельная фаза**: 500 синтетических событий типов:

| Тип события | `is_manual_override` |
|---|---|
| `MANUAL_PRICE_OVERRIDE` | true |
| `MANUAL_DISCOUNT` | true |
| `INGREDIENT_SUBSTITUTION` | true |
| `QUALITY_CHECK_FAILED` | false |

События WASTE и ADJUSTMENT также публикуются из `generate_inventory_movements()`.

---

## 4. Error Injection

### 4.1. Типы ошибок

| Тип ошибки | Описание | Применимые таблицы |
|---|---|---|
| `NULL_VALUE` | Случайное поле получает `NULL` | orders, order_lines, order_reviews |
| `NEGATIVE_PRICE` | Отрицательная цена (`base_price`) | order_lines, inventory |
| `INVALID_TRANSITION` | Некорректный статус заказа (не из `VALID_TRANSITIONS`) | orders |
| `FUTURE_TIMESTAMP` | Временная метка > 3 лет в будущем | orders, order_lines, order_reviews |
| `DUPLICATE_PK` | Повторяющийся первичный ключ | orders, order_lines, order_reviews |

**Специфика DUPLICATE_PK**: каждый `DUPLICATE_PK` — это отдельная запись с уже использованным `order_id`, публикуемая только в Redpanda CDC-топик. Дополнительно в конце генерации создаётся ~50 (0.5% от 10,000) дублирующих записей для orders.

### 4.2. Механизм

```
should_inject() — random.random() < 0.05 (ровно 5 из 100 записей)
       │
       ▼
pick_error_type(table) — выбирает допустимый тип для таблицы
       │
       ▼
corrupt_*_for_redpanda(clean) — строит испорченную копию записи
       │
       ▼
publish_corrupt_*() → _queue_corrupt_to_batch() → ERRORS.record()
       │
       ▼
_flush_redpanda_batch() — пакетная отправка в Redpanda REST Proxy
```

Ошибки аккумулируются в пакеты и отправляются через Redpanda REST Proxy (порт 8082) батчами до 200 записей.

### 4.3. Error Manifest

Файл `error_manifest.json` содержит:
- **summary**: общее количество ошибок, breakdown по типам, процент.
- **records**: до 500 детальных записей (полный список может быть больше).

Структура записи:
```json
{
  "error_id": "e7f2b35e-...",
  "error_type": "NULL_VALUE",
  "table": "order_lines",
  "timestamp": "2026-07-04T17:38:10.447642+00:00",
  "details": {
    "line_id": "3a37f26e-...",
    "corrupted_fields": ["line_id", "order_id", "item_id", ...]
  }
}
```

**Реальные показатели** (последний прогон): 2,256 ошибок (~4.5% от общего числа записей):
- NULL_VALUE: 578
- DUPLICATE_PK: 633
- FUTURE_TIMESTAMP: 539
- NEGATIVE_PRICE: 384
- INVALID_TRANSITION: 122

---

## 5. CDC Event Generation

### 5.1. Debezium-совместимые события

Генератор **не эмулирует** Debezium напрямую — он создаёт **реальные изменения в PostgreSQL**, которые Debezium connector захватывает через WAL:

1. **INSERT**: каждая запись вставляется в PG → Debezium генерирует `c` (create) событие.
2. **UPDATE**: каждая смена статуса заказа выполняется через `UPDATE orders SET status=..., updated_at=...` → Debezium генерирует `u` (update) событие.

Таким образом, один заказ генерирует **4–6 CDC-событий** (INSERT + 3–5 UPDATE).

### 5.2. Corrupt CDC в Redpanda

Параллельно 5% записей публикуются **напрямую в Redpanda** через REST Proxy в бинарном формате Kafka (Base64-encoded key/value):

| Топик Redpanda | Содержимое |
|---|---|
| `oltp.public.orders` | Испорченные order-записи |
| `oltp.public.order_lines` | Испорченные order_line-записи |
| `oltp.public.order_reviews` | Испорченные review-записи |
| `operation_events` | Все operation events (чистые и из inventory) |

### 5.3. Deterministic UUID

```python
def random_uuid() -> str:
    return '{:04x}{:04x}-{:04x}-{:04x}-{:04x}-{:04x}{:04x}{:04x}'.format(
        random.getrandbits(16), random.getrandbits(16), ...
    )
```

Все UUID в генераторе (order_id, customer_id, review_id, line_id, error_id) создаются через `random_uuid()` вместо `uuid.uuid4()` для воспроизводимости.

### 5.4. Timestamp Handling

- `created_at` — время создания записи (равномерно распределено на интервале `NOW - 180d` … `NOW`).
- `updated_at` — для заказов: время последнего перехода статуса.
- Все timestamp в ISO 8601 с timezone (UTC).
- `FUTURE_THRESHOLD = NOW + 3 года` — временные метки за этим порогом считаются ошибочными.

---

## 6. Конфигурация

### 6.1. Аргументы командной строки

| Аргумент | Описание | По умолчанию |
|---|---|---|
| *Без аргументов* | Полный прогон с очисткой таблиц | — |
| `--no-clear` | Не очищать таблицы перед генерацией (append mode) | — |
| `--seed N` | Фиксированный seed для random | `42` |

### 6.2. Переменные окружения

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `PG_HOST` | Хост PostgreSQL | `localhost` |
| `PG_PORT` | Порт PostgreSQL | `5432` |
| `PG_USER` | Пользователь PG | `oltp_user` |
| `PG_PASSWORD` | Пароль PG | `oltp_pass` |
| `PG_DB` | База данных PG | `oltp` |
| `REDPANDA_REST_URL` | Redpanda REST Proxy URL | `http://localhost:8082` |
| `REDPANDA_BROKERS` | Redpanda bootstrap brokers | `localhost:9092` |

### 6.3. Настраиваемые параметры (в коде)

| Параметр | Значение | Описание |
|---|---|---|
| `NUM_ORDERS` | 10,000 | Количество заказов |
| `NUM_INVENTORY_MOVEMENTS` | 5,000 | Количество случайных движений инвентаря |
| `NUM_REVIEWS` | 1,000 | Количество отзывов |
| `ERROR_RATE` | 0.05 | Доля ошибочных записей (5%) |
| `NUM_CAFES` | 10 | Количество кафе |
| `NUM_EMPLOYEES` | 50 | Количество сотрудников |
| `NUM_CUSTOMERS` | 800 | Количество клиентов |
| `PAST_START` | NOW - 180d | Начало периода генерации (6 месяцев) |
| `_REDPANDA_BATCH_SIZE` | 200 | Размер пакета для Redpanda REST Proxy |
| `BATCH_SIZE` | 500 | Размер пакета для PostgreSQL INSERT |

---

## 7. Результаты генерации

### 7.1. Таблицы PostgreSQL (OLTP)

| Таблица | Строк | Примечание |
|---|---|---|
| `cafes` | 10 | Названия на русском, города РФ |
| `categories` | 5 | Закуски, Супы, Горячее, Десерты, Напитки |
| `ingredients` | 30 | Стоимость, срок хранения, единицы измерения |
| `menu_items` | 15 | От Паста Карбонара (650₽) до Стейк Рибай (2,200₽) |
| `recipe_ingredients` | 82 | Состав каждого блюда (2–7 ингредиентов) |
| `employees` | 50 | 5 ролей, распределены по кафе |
| `customers` | 800 | 4 loyalty tiers, email, телефон |
| `customer_addresses` | ~1,100 | 1–3 адреса на клиента |
| `orders` | 10,000 | Полный жизненный цикл, DELIVERY/DINE_IN/PICKUP |
| `order_lines` | ~34,500 | 1–6 позиций на заказ |
| `order_reviews` | 1,000 | Рейтинг 1–5, комментарии |
| `inventory_movements` | ~8,500 | 3,000 initial + 600 safety + 5,000 random |

### 7.2. Топики Redpanda

| Топик | Тип данных | ~Событий |
|---|---|---|
| `oltp.public.orders` | CDC: испорченные заказы | ~500 |
| `oltp.public.order_lines` | CDC: испорченные позиции | ~1,700 |
| `oltp.public.order_reviews` | CDC: испорченные отзывы | ~50 |
| `operation_events` | Event Sourcing: все operation events | ~30,500 |

### 7.3. Выходные файлы

| Файл | Описание |
|---|---|
| `generator.log` | Лог выполнения (INFO/ERROR). Каждый запуск дописывается. |
| `error_manifest.json` | Манифест ошибок: summary + 500 записей. Перезаписывается при каждом запуске. |

### 7.4. Статистика выполнения

Типичный прогон (seed=42):
```
============================================================
  Generation complete in ~37s
  Error Injection Summary:
    Total errors injected: 2256
      NULL_VALUE: 578
      DUPLICATE_PK: 633
      FUTURE_TIMESTAMP: 539
      NEGATIVE_PRICE: 384
      INVALID_TRANSITION: 122
    Error rate: 4.5%
============================================================
```

---

## 8. Примеры использования

### 8.1. Базовый запуск (очистка + генерация)

```bash
python generator.py
```

Очищает все таблицы (TRUNCATE CASCADE), генерирует полный набор данных.

### 8.2. Детерминированный запуск

```bash
python generator.py --seed 42
```

Фиксирует seed = 42. При каждом запуске с этим seed генерируются **идентичные** данные (те же UUID, те же заказы, те же ошибки).

### 8.3. Инкрементальный запуск (без очистки)

```bash
python generator.py --no-clear
```

Не очищает таблицы. Новые данные добавляются к существующим (append mode). Полезно для накопления данных при тестировании CDC-потоков.

### 8.4. Кастомный seed + no-clear

```bash
python generator.py --seed 123 --no-clear
```

### 8.5. С переопределением переменных окружения

```bash
PG_HOST=192.168.1.100 PG_PORT=5433 python generator.py --seed 42
```

### 8.6. Проверка результатов

```bash
# Проверить количество строк в PostgreSQL
psql -h localhost -U oltp_user -d oltp -c "
  SELECT 'orders' AS tbl, count(*) FROM orders UNION ALL
  SELECT 'order_lines', count(*) FROM order_lines UNION ALL
  SELECT 'order_reviews', count(*) FROM order_reviews UNION ALL
  SELECT 'inventory_movements', count(*) FROM inventory_movements;
"

# Проверить error manifest
python -c "import json; d=json.load(open('error_manifest.json')); print(d['summary'])"

# Проверить логи
tail -20 generator.log
```

---

## 9. Обработка ошибок и отказоустойчивость

- **Redpanda недоступен**: ошибки логируются (`logger.error`), генерация **не прерывается** — чистые данные продолжают писаться в PostgreSQL.
- **Redpanda timeout**: REST Proxy-запросы имеют таймаут 15–30 сек с 3 повторами (exponential backoff: 0.5с, 1.0с, 1.5с).
- **Pipeline abort (psycopg)**: предупреждение в лог, транзакция продолжается.
- **Windows compatibility**: используется `SelectorEventLoop` вместо `ProactorEventLoop` (строка 1153–1154).

---

## 10. Ограничения

- **Нет конкурентной записи**: один генератор — одно подключение. Для эмуляции реальной OLTP-нагрузки нужны несколько параллельных экземпляров.
- **Нет реалистичных пиков**: заказы распределены равномерно по времени, без дневных/недельных паттернов.
- **Redpanda REST Proxy**: используется REST API (порт 8082), а не нативный Kafka-протокол. Это медленнее, но проще в настройке.
- **Seed data захардкожена**: названия кафе, меню, ингредиенты — в коде. Для кастомизации нужно редактировать `generator.py`.
