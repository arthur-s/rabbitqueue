# План реализации и методика НТ `rabbitqueue` (Python + RabbitMQ)

Парный учебный проект к `pgqueue` для проведения идентичного 1-часового нагрузочного тестирования (`soak-1h`) и честного сравнения 3 подходов:
1. `pgqueue` — PostgreSQL `FOR UPDATE / FOR NO KEY UPDATE SKIP LOCKED` + WFQ
2. `rabbitqueue (tiered)` — классический RabbitMQ на 3 приоритетных очередях (`sms.tx`, `sms.vip`, `sms.bulk`)
3. `rabbitqueue (per-tenant)` — мультитенантный RabbitMQ (`sms.acct.<id>.tx/.bulk`) + WFQ-диспетчер

---

## 1. Единый сценарий 1-часового нагрузочного тестирования (`soak-1h`)

Параметры по умолчанию полностью совпадают с `pgqueue`:
- `RABBITQUEUE_CHANNELS=auto` (`os.cpu_count()`), авто-масштабирование `worker_concurrency`, `tx_reserved`, `vip1_guaranteed`, `vip2_guaranteed`, `standard_max`.
- `RABBITQUEUE_GATEWAY_MEAN_LATENCY_MS=2000` (2 секунды, логнормальный джиттер ±25% + 1% медленный хвост).
- Детерминированный `seed=42`, 5 фаз (доступны также `smoke-2m` и `demo-10m`):

| Фаза | Время (`soak-1h`) | События в генераторе | Что сравниваем (`pg` vs `rmq-tiered` vs `rmq-per-tenant`) |
| :--- | :---: | :--- | :--- |
| **1. Baseline** | 00:00 – 10:00 | Стабильный OTP (10 аккаунтов) + лёгкие пачки `std_bulk_c` | Базовая задержка OTP и накладные расходы claim/basic_get. |
| **2. Noisy Neighbor Storm** | 10:00 – 25:00 | `std_bulk_a` и `std_bulk_b` заливают массовый bulk; параллельно OTP и мелкие пачки `std_bulk_c` | Просадка Jain's Fairness Index в `tiered` (FIFO HoL) vs удержание ~0.98 в `pgqueue` и `per-tenant`. |
| **3. VIP Reservation & Elasticity** | 25:00 – 40:00 | 5 стандартных bulk + волны VIP-1 и VIP-2 (VIP-2 замолкает в середине фазы) | Эффект общей VIP-очереди в `tiered` vs независимые гарантии и эластичное освобождение в `per-tenant` и `pgqueue`. |
| **4. Chaos & Failures** | 40:00 – 50:00 | 15% transient errors + simulated crashes + отмена кампании `std_bulk_d` | TTL/DLX backoff, мгновенный AMQP requeue при сбросе канала, ленивая отмена кампании vs SQL `UPDATE`. |
| **5. Soak & Final Drain** | 50:00 – 60:00 | Смешанная нагрузка (40% фазы), затем полный дожим до нуля | Стабильность RAM брокера, числа очередей, claim p95 и строгий баланс сообщений. |

---

## 2. Этапы реализации

- [x] **Этап 1:** Скелетон проекта, Docker Compose (`rabbitmq:3-management-alpine` + `--profile distributed`), `rabbitmq.conf`, `Dockerfile`, `Makefile`, `pyproject.toml`, документация.
- [ ] **Этап 2:** Конфигурация (`config.py`), доменные модели (`models.py`), 17 аккаунтов (`accounts.py`), перенос `loadgen/`, `worker/gateway.py`, `telemetry/schema.py`.
- [ ] **Этап 3:** Брокерный слой `broker/` (`connection.py`, `management.py`, `protocol.py`, `state.py`, `topology.py`, `repository.py`) с режимами `tiered` и `per-tenant`, Token Queue `sms.channels.tokens`, TTL/DLX и ленивой отменой.
- [ ] **Этап 4:** Воркеры (`worker/runner.py`), maintenance (`RetryRouter` + `Reaper`), телеметрия (`collector.py`, `dashboard.py`, `reporter.py` с 2/3-way `compare`) и CLI (`cli.py`).
- [ ] **Этап 5:** Быстрые автотесты `pytest` (обе топологии, TTL/DLX, отмена, crash/zombie, лимит каналов, отчёты + `compare`), проверка `ruff` и сборка Docker-образа.

---

## 3. Проверочный чеклист (без запуска длительного `run`)

1. `ruff check src tests` — без ошибок и предупреждений.
2. `docker build -t rabbitqueue:local .` — успешная сборка образа.
3. `pytest -v` против локального `rabbitmq:3-management-alpine` (короткие TTL `100ms` в тестах):
   - конфиг (`auto` CPU, `2000ms`, `topology`) и отчёты/сравнение `pg` vs `rmq-tiered` vs `rmq-per-tenant`;
   - режим `tiered` (OTP fast-lane, VIP priority, честный FIFO HoL в `sms.bulk`, лимит `N` каналов);
   - режим `per-tenant` (Tier 0 OTP, 50/50 справедливость standard bulk, VIP-гарантии и эластичность);
   - надёжность (TTL/DLX ретраи до `dead`, permanent → `failed`, crash redelivery, lease expiry + zombie protection, ленивая отмена, конкуренция 20 воркеров за 10 каналов).
