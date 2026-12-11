# Архитектура очереди отправки SMS на RabbitMQ (`rabbitqueue`)

Документ описывает проектирование мультитенантной очереди отправки SMS поверх **RabbitMQ** с ограниченным глобальным пулом из `N` параллельных каналов (например, `10` каналов), поддержкой двух переключаемых топологий (`tiered` и `per-tenant`), отложенных ретраев через TTL/DLX, ленивой отмены кампаний и единым форматом телеметрии для честного сравнения с `pgqueue` (PostgreSQL `SKIP LOCKED`).

---

## 1. Почему в `rabbitqueue` два режима топологии (`RABBITQUEUE_TOPOLOGY`)

Классическое сравнение «PostgreSQL vs RabbitMQ» часто оказывается предвзятым в одну из сторон:
- Если сделать в RabbitMQ одну общую очередь `sms.bulk`, сравнение покажет провал справедливости, но критики справедливо заметят, что «в RabbitMQ можно сделать очереди на каждого клиента».
- Если сразу построить сложный внешний WFQ-планировщик поверх десятков/тысяч per-tenant очередей, потеряется наглядность того, **как работает типовой RabbitMQ из коробки** и **какую цену сложности** приходится платить за справедливость.

Поэтому `rabbitqueue` поддерживает оба режима через `.env` (`RABBITQUEUE_TOPOLOGY=tiered|per-tenant`) и флаг CLI `--topology`, фиксируя режим в `metadata.json` (`backend: "rabbitmq-tiered"` или `"rabbitmq-per-tenant"`) для 3-стороннего сравнения:

**`pgqueue` (PostgreSQL) vs `rabbitqueue (tiered)` vs `rabbitqueue (per-tenant)`**.

---

## 2. Глобальный лимит `N` каналов без внешней БД (AMQP Token Queue)

В `pgqueue` глобальный пул каналов хранится в 10-строчной таблице `sending_channels`. В распределённом RabbitMQ (например, 3 контейнера воркеров `--scale worker=3` × 5 корутин = 15 воркеров на 10 каналов) локального `asyncio.Semaphore` недостаточно.

Чтобы реализовать строгий глобальный лимит **исключительно средствами RabbitMQ** (без PostgreSQL и Redis), используется паттерн **AMQP Token Queue (`sms.channels.tokens`)**:

```mermaid
flowchart TD
    PUB["LoadGenerator / CLI enqueue"] -->|"publish + confirm"| EX["Exchange: sms.exchange (direct)"]
    EX -->|"tiered: tx / vip / bulk<br/>per-tenant: acct.ID.tx / acct.ID.bulk"| Q["Рабочие очереди SMS"]

    TOK["Queue: sms.channels.tokens<br/>(ровно N токенов channel_id=1..N)"] -->|"1. Checkout token (unacked)"| W["Worker Pool (1..K контейнеров)"]
    Q -->|"2. Claim SMS (unacked, prefetch=1)"| W
    W -->|"3. MockSmsGateway (~2000ms)"| GW["SMS-шлюз"]
    GW -->|"Result"| W
    W -->|"4a. Ack SMS + Nack(requeue=True) token"| TOK
    W -->|"4b. Retry -> TTL+DLX / Permanent -> sms.failed / Exhausted -> sms.dlq"| DLX["Retry & DLX"]
    W -.->|"Lifecycle events"| EV["Fanout: sms.events"]
    EV -.-> OBS["watch / TelemetryCollector / WFQ sync"]
```

### Гарантии паттерна Token Queue
1. **Инициализация:** `broker init` / `broker reset` кладёт в classic durable очередь `sms.channels.tokens` ровно `N` токенов (`channel_id = 1..N`).
2. **Токены никогда не ack'аются:**
   - Взятие канала: `basic_get("sms.channels.tokens", no_ack=False)` — токен становится `unacked` на выделенном AMQP-канале воркера.
   - Освобождение канала: `basic_nack(token.delivery_tag, requeue=True)` — RabbitMQ атомарно возвращает токен обратно в `sms.channels.tokens`.
3. **Автоматическое восстановление после `SIGKILL` / `docker kill`:**
   - Если контейнер падает, удерживая токен и неподтверждённую SMS, брокер обнаруживает разрыв TCP/AMQP-канала и **автоматически** возвращает в очереди и токен канала, и SMS (с `redelivered=True`). Утечка слотов канала невозможна.
4. **Защита от зависаний (Watchdog + Zombie Protection):**
   - Локальный lease watchdog (`reclaim_expired_leases`) при превышении `lease_seconds` принудительно закрывает AMQP-канал «зависшего» воркера (вызывая мгновенный requeue на стороне брокера) и удаляет запись из таблицы активных доставок. Поздний `ack`/`nack` от зомби-воркера безопасно отклоняется (`False` / `"stale"`).
5. **Отсутствие лишнего polling в простое:**
   - Если после проверки очередей подходящей SMS нет, воркер мгновенно возвращает токен (`nack(requeue=True)`) и засыпает на подписке fanout-обменника `sms.wakeup` (аналог `LISTEN/NOTIFY` в PostgreSQL) с резервным таймаутом `poll_fallback_seconds`.

---

## 3. Топология 1: `tiered` (Классический RabbitMQ)

### Очереди и привязки
- `sms.exchange` (`direct`, durable):
  - `tx` → `sms.tx` (весь `Lane.TRANSACTIONAL` — OTP/2FA)
  - `vip` → `sms.vip` (весь `Lane.BULK` от аккаунтов `AccountTier.VIP`)
  - `bulk` → `sms.bulk` (весь `Lane.BULK` от аккаунтов `AccountTier.STANDARD`)
- Broker-native Retry (TTL + DLX напрямую обратно в `sms.exchange`, 3 ступени backoff):
  - `sms.retry.tx.{1,2,3}` → DLX в `sms.exchange` (`tx`)
  - `sms.retry.vip.{1,2,3}` → DLX в `sms.exchange` (`vip`)
  - `sms.retry.bulk.{1,2,3}` → DLX в `sms.exchange` (`bulk`)
- Терминальные очереди (`sms.dlx`, `direct`):
  - `dlq` → `sms.dlq` (исчерпаны попытки `max_attempts`)
  - `failed` → `sms.failed` (постоянная ошибка шлюза, например 400 Bad Phone)

### Логика выбора сообщения (Work-Conserving Priority)
Каждый воркер работает через выделенный AMQP-канал с `prefetch_count = RABBITQUEUE_PREFETCH_COUNT` (по умолчанию `1`). Захватив токен канала, воркер опрашивает очереди в приоритетном порядке:
1. **`sms.tx`** — всегда проверяется первым (быстрый OTP даже под 100% bulk-штормом).
2. **`sms.vip`** — проверяется вторым, если текущих VIP-каналов меньше суммы VIP-гарантий (`vip1_g + vip2_g`).
3. **`sms.bulk`** — занимает оставшиеся каналы (и до 100% каналов в Phase 2, когда VIP молчит).
4. **`sms.vip` (burst-fallback)** — если `sms.bulk` пуста, VIP может занять простаивающие каналы сверх базовой квоты.

### Сильные стороны и честные ограничения `tiered`
- **Плюсы:** всего ~15 статических очередей независимо от числа клиентов; низкие накладные расходы; быстрый OTP (`sms.tx`); 100% broker-native DLX-ретраи без промежуточного роутера; высокая утилизация каналов.
- **Ограничения (проявляются на графиках):**
  1. **Head-of-Line Blocking в `sms.bulk`:** `std_bulk_a`, `std_bulk_b`, `std_bulk_c` попадают в единую FIFO-очередь. Массовая рассылка `std_bulk_a` монополизирует все bulk-каналы до своего окончания → **Jain's Fairness Index падает до ~0.35–0.55** (против ~0.98 в `pgqueue`).
  2. **FIFO внутри `sms.vip`:** `vip_gold_1` и `vip_silver_2` делят одну очередь `sms.vip`, поэтому длинная волна VIP-1 блокирует VIP-2.
  3. **Ленивая отмена кампании:** отменённая рассылка `std_bulk_d` лежит внутри `sms.bulk`, пока не дойдёт до головы очереди.

---

## 4. Топология 2: `per-tenant` (Мультитенантный справедливый RabbitMQ)

### Очереди и привязки
- `sms.exchange` (`direct`, durable):
  - Для каждого аккаунта `id` создаётся пара очередей `sms.acct.<id>.tx` (`acct.<id>.tx`) и `sms.acct.<id>.bulk` (`acct.<id>.bulk`).
  - На стенде из 17 аккаунтов это **34 рабочие очереди** (при 1 000 тенантов — 2 000+ очередей, что создаёт нагрузку на Erlang-процессы и RAM брокера).
- Shared Retry Buckets + `RetryRouter` (вместо `34 × 3 = 102` retry-очередей):
  - `sms.retry.wait.{1,2,3}` (фиксированный `x-message-ttl = base, 2*base, 4*base`) → DLX в `sms.retry.exchange` (`retry.ready`) → `sms.retry.ready`.
  - Фоновый `RetryRouter` (`maintenance`) читает `sms.retry.ready`, проверяет отмену кампании и перепубликует сообщение в `sms.exchange` по заголовку `x-origin-routing-key`.

### 5-уровневый WFQ-планировщик (аналог `pgqueue`)
Диспетчер поддерживает локальный кэш непустых очередей `active_queues` (обновляется при `enqueue`, `RetryRouter` и периодической сверке с брокером) и виртуальные часы `vtime` / `sys_vtime` (Start-Time Fair Queuing):

| Уровень | Условие | Назначение |
| :---: | :--- | :--- |
| **Tier 0** | `lane == TX`, `global_tx_in_flight < tx_reserved`, `in_flight < max_channels` | Неблокируемый fast-lane для OTP |
| **Tier 1** | `in_flight < guaranteed_channels` | Независимые гарантии для VIP-1 и VIP-2 (`in_flight / guaranteed ASC`) |
| **Tier 2** | `lane == TX`, `in_flight < max_channels` | Приоритет всплесков транзакционного трафика |
| **Tier 3** | `lane == BULK`, `in_flight < max_channels` | Справедливое разделение bulk по `in_flight / weight` + `vtime` |
| **Tier 4** | `burst_allowed == True` | Work-conserving догрузка простаивающих каналов |

### Цена сложности `per-tenant` в RabbitMQ
- Число очередей растёт как $O(2 \cdot N_{\text{tenants}})$.
- Требуется дополнительный `RetryRouter` для возврата TTL-ретраев в нужную per-tenant очередь.
- В мультиконтейнерном режиме (`--scale worker=3`) глобальный лимит `N` каналов строгий (через `sms.channels.tokens`), но состояние `in_flight` и `vtime` синхронизируется между контейнерами **eventually consistent** по fanout-обменнику `sms.events` (в отличие от строго ACID-состояния в PostgreSQL).

---

## 5. Отмена кампаний (`cancel_campaign`) и телеметрия

### Ленивая отмена (Lazy Cancellation)
AMQP не поддерживает выборочное удаление сообщений из середины очереди по метаданным. `cancel_campaign(campaign_id)`:
1. Записывает `campaign_id` в реестр отменённых кампаний и публикует широковещательное сообщение в fanout-обменник `sms.control` (все воркеры и `RetryRouter` получают его мгновенно).
2. При заборе сообщения с отменённым `campaign_id` воркер немедленно делает `basic_ack` без вызова SMS-шлюза, увеличивает счётчик `canceled` и на том же токене канала берёт следующую SMS.
3. В режиме `per-tenant` очередь отменённой кампании (`sms.acct.6.bulk`) вычищается за миллисекунды при первом же обращении к ней, тогда как в `tiered` сообщения ждут прохождения головы `sms.bulk`.

### Сбор метрик RabbitMQ и единый формат с `pgqueue`
- **RabbitMQ Management HTTP API** (`collect_statistics_interval = 1000` в `docker/rabbitmq.conf`):
  - `GET /api/overview` → версия брокера, число очередей, соединений, каналов.
  - `GET /api/nodes` → расход RAM (`mem_used`).
  - `GET /api/queues/%2F` → `messages_ready`, `messages_unacknowledged`.
- **Event Stream (`sms.events`):** передаёт события `channel.claimed`, `channel.finished`, `channel.crashed`, `batch.enqueued` для живого `rabbitqueue watch`, расчёта точных перцентилей в `rabbitqueue run --external-workers` и по-аккаунтного учёта `queued_bulk` в режиме `tiered`.
- **Совместимость артефактов (`results/runs/<run_id>/`):**
  `metadata.json`, `timeseries.csv`, `per_account_timeseries.csv`, `message_latencies.csv.gz`, `summary.json` полностью совместимы с `pgqueue`, что позволяет сравнивать любые комбинации прогонов командой `compare`.

---

## 6. Сводная матрица компромиссов

| Критерий | `pgqueue` (PostgreSQL) | `rabbitqueue (tiered)` | `rabbitqueue (per-tenant)` |
| :--- | :--- | :--- | :--- |
| **OTP isolation (Tier 0)** | Отлично | Отлично | Отлично |
| **Справедливость bulk (Jain's Index)** | Отлично (~0.98) | Низкая (~0.35–0.55, FIFO HoL) | Отлично (~0.98) |
| **VIP-гарантии (VIP-1 + VIP-2)** | Независимые (ACID) | Общая FIFO-очередь `sms.vip` | Независимые (WFQ) |
| **Число сущностей при 1000 тенантов** | 1 таблица + 1 partial index | ~15 статических очередей | 2 000+ очередей + роутер |
| **Отмена кампании** | Мгновенный `UPDATE` в SQL | Ленивый drop по доходу до головы | Ленивый drop (быстрый по очереди) |
| **Восстановление при `SIGKILL`** | Lease Reaper (`lease_seconds`) | Мгновенный AMQP requeue на разрыве | Мгновенный AMQP requeue на разрыве |
| **Распределённое состояние WFQ** | Строго ACID в Postgres | Не требуется (FIFO в брокере) | Eventual consistency через `sms.events` |
