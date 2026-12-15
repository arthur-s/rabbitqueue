# rabbitqueue — Multi-Tenant SMS Queue on RabbitMQ (`tiered` vs `per-tenant`)

Учебный pet-проект и парный репозиторий к `pgqueue`, демонстрирующий реализацию мультитенантной очереди отправки SMS поверх **RabbitMQ** с переключаемой топологией и единым форматом телеметрии для честного сравнения **PostgreSQL `SKIP LOCKED` vs RabbitMQ**:

- **Переключатель топологии (`RABBITQUEUE_TOPOLOGY=tiered|per-tenant` и `--topology`):**
  - **`tiered` (классический RabbitMQ):** 3 приоритетные очереди (`sms.tx`, `sms.vip`, `sms.bulk`) + broker-native TTL/DLX ретраи. Показывает сильные стороны RabbitMQ (быстрый OTP, приоритет VIP, простая топология) и классическое ограничение FIFO внутри `sms.bulk` (блокировка «шумным соседом» и просадка Jain's Fairness Index).
  - **`per-tenant` (справедливый мультитенантный RabbitMQ):** отдельные очереди по аккаунтам (`sms.acct.<id>.tx` / `sms.acct.<id>.bulk`) + 5-уровневый WFQ-диспетчер (Tier 0 OTP, VIP-гарантии, `in_flight / weight` + `vtime`). Показывает, какой ценой сложности в RabbitMQ достигается справедливость уровня `pgqueue`.
- **Строгий глобальный пул `N` каналов отправки без внешней БД:** распределённый AMQP Token Queue (`sms.channels.tokens`), гарантирующий `<= N` параллельных SMS даже при масштабировании контейнеров (`--scale worker=3`) и мгновенно возвращающий слот при `SIGKILL`.
- **Надёжность без сторонних плагинов:** ступенчатые TTL/DLX retry-очереди (без TTL head-of-line blocking), отдельные `sms.dlq` и `sms.failed`, восстановление unacked при сбросе AMQP-канала, watchdog зависших доставок и ленивая отмена кампаний через fanout `sms.control`.
- **Единый формат 1-часового НТ и `compare`:** идентичный 5-фазный генератор нагрузки, мок-шлюз SMS (**2000 мс** по умолчанию), сбор метрик RabbitMQ через Management HTTP API, живой Rich TUI и команда `rabbitqueue compare` (2-way и 3-way сравнение с прогонами `pgqueue`).

---

## Быстрый старт

```bash
# 1. Скопировать конфигурацию и при необходимости выбрать RABBITQUEUE_TOPOLOGY=tiered|per-tenant
cp .env.example .env

# 2. Поднять RabbitMQ 3 (Management UI: http://localhost:15673, AMQP: 5673)
make up

# 3. Создать виртуальное окружение и установить проект
make install

# 4. Посмотреть эффективную конфигурацию (auto -> CPU, задержка 2000ms, топология)
make config

# 5. Инициализировать обменники, очереди и токены каналов
make init-broker TOPOLOGY=tiered
# или: make init-broker TOPOLOGY=per-tenant

# 6. Прогнать автотесты (обе топологии, TTL/DLX, отмена, краши, отчёты и compare)
make test
```

## Запуск нагрузочного тестирования и сравнение с `pgqueue`

```bash
# Короткий 2-минутный прогон
make run-smoke TOPOLOGY=tiered
make run-smoke TOPOLOGY=per-tenant

# 10-минутный демо-прогон
make run-demo TOPOLOGY=tiered

# Полный 1-часовой soak-тест для обеих топологий
make run-1h-tiered
make run-1h-per-tenant

# Переопределение параметров из CLI:
.venv/bin/rabbitqueue run --profile soak-1h --topology per-tenant --channels 10 --latency-ms 2000

# Перегенерация отчёта из сохранённой папки прогона:
.venv/bin/rabbitqueue report results/runs/<run_id>

# 2-way сравнение: PostgreSQL vs RabbitMQ
.venv/bin/rabbitqueue compare ../pgqueue/results/runs/<pg_run_id> results/runs/<rmq_run_id>

# 3-way сравнение: PostgreSQL vs RabbitMQ (tiered) vs RabbitMQ (per-tenant)
.venv/bin/rabbitqueue compare \
    ../pgqueue/results/runs/<pg_run_id> \
    results/runs/<rmq_tiered_run_id> \
    --run-c results/runs/<rmq_per_tenant_run_id>
```

---

## Мультиконтейнерный режим (Docker Compose `--profile distributed`)

```bash
# 1. Поднять RabbitMQ + broker-init + maintenance + 3 контейнера воркеров (3 x 5 = 15 воркеров на 10 каналов)
make up-distributed WORKERS=3 TOPOLOGY=per-tenant

# 2. В отдельном терминале открыть живой монитор каналов, очередей и RAM брокера:
make watch TOPOLOGY=per-tenant

# 3. Закинуть пачку SMS из CLI:
.venv/bin/rabbitqueue enqueue --topology per-tenant --account 3 --count 200 --lane bulk --campaign-id 101
.venv/bin/rabbitqueue enqueue --topology per-tenant --account 1 --count 60 --lane bulk --campaign-id 102
.venv/bin/rabbitqueue enqueue --topology per-tenant --account 8 --count 10 --lane tx

# 4. Убить один из контейнеров воркеров и наблюдать мгновенный AMQP requeue токенов и SMS:
docker kill rabbitqueue-worker-2
make logs-workers

# 5. Либо прогнать сценарный генератор нагрузки против внешних контейнеров воркеров:
.venv/bin/rabbitqueue run --profile smoke-2m --topology per-tenant --external-workers

# 6. Остановить распределённый стенд:
make down-distributed
```

---

## Основные переменные конфигурации (`.env`)

| Переменная | По умолчанию | Назначение |
| :--- | :---: | :--- |
| `RABBITQUEUE_TOPOLOGY` | `tiered` | Режим топологии: `tiered` (3 очереди) или `per-tenant` (очереди на аккаунт + WFQ). |
| `RABBITQUEUE_PREFETCH_COUNT` | `1` | AMQP QoS `prefetch_count` на канал воркера. |
| `RABBITQUEUE_CHANNELS` | `auto` | Глобальное число параллельных каналов (`auto` = CPU хоста, либо целое число). |
| `RABBITQUEUE_WORKER_CONCURRENCY` | `auto` | Число асинхронных воркеров (`auto` = `RABBITQUEUE_CHANNELS`). |
| `RABBITQUEUE_TX_RESERVED_CHANNELS` | `auto` | Каналы Tier 0 fast-lane для OTP (`auto` ≈ 20% каналов). |
| `RABBITQUEUE_VIP1_GUARANTEED_CHANNELS` | `auto` | Гарантированные каналы для VIP-1 (`auto` ≈ 30% каналов). |
| `RABBITQUEUE_VIP2_GUARANTEED_CHANNELS` | `auto` | Гарантированные каналы для VIP-2 (`auto` ≈ 20% каналов). |
| `RABBITQUEUE_STANDARD_MAX_CHANNELS` | `auto` | Мягкий предел каналов для обычных клиентов при конкуренции. |
| `RABBITQUEUE_GATEWAY_MEAN_LATENCY_MS` | `2000` | Средняя задержка отправки одной SMS в мс (2 секунды). |
| `RABBITQUEUE_RETRY_BASE_BACKOFF_SECONDS` | `5.0` | Базовый TTL первой ступени ретрая (5s → 10s → 20s). |
| `RABBITQUEUE_AMQP_URL` | `amqp://...@localhost:5673/` | AMQP-адрес RabbitMQ (порт 5673). |
| `RABBITQUEUE_MANAGEMENT_URL` | `http://localhost:15673/api` | URL Management HTTP API (порт 15673). |

Полный список параметров см. в [.env.example](.env.example).

---

## Результаты нагрузочного тестирования

Сохранённые отчёты прогонов хранятся в `results/reports/`:

- **[RabbitMQ `tiered` (`demo-10m`, 60 каналов, 50 мс) — PDF-отчёт](results/reports/rabbitmq-tiered-load-test-report-demo-10m-60ch-50ms.pdf)** (`20261211_104113_rabbitmq-tiered_demo-10m`, RabbitMQ 3.13.7 / Erlang 26.2.5.16, длительность `670.2 с`)

| Метрика | Значение |
| :--- | :--- |
| Доставлено / поставлено в очередь | `570,371 / 615,428` (отменено: `42,000`, ошибок: `2,904`, DLQ: `153`, остаток: `0`) |
| Ожидание OTP (p50 / p95 / p99) | `2 мс / 14 мс / 5,071 мс` (всего OTP: `58,953`) |
| Выполнение VIP-гарантий (SLA) | `51.3%` (VIP p95: `143,720 мс` против Bulk p95: `317,521 мс`) |
| Индекс справедливости (Jain) | `0.2706` (ожидаемое поведение FIFO в режиме `tiered`) |
| Скорость и загрузка каналов | `851.02 SMS/с` · загрузка `79.8%` · AMQP Claim p95: `9.84 мс` |
| Надёжность и восстановление | `1,571 / 1,571` возвратов (имитаций падений: `1,571`, ретраев: `24,657`) |
| Здоровье RabbitMQ | `ready` в конце: `3` (пик `242,393`) · `unacked`: `0` (пик `89`) · RAM: `301.99 МБ` (пик `339.64 МБ`) · очередей: `15` |

---

## Документация

- [Архитектура RabbitMQ: tiered vs per-tenant, Token Queue и DLX](docs/ARCHITECTURE.md)
- [План реализации и методика 1-часового НТ](docs/PLAN.md)
