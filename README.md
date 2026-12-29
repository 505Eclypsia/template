# TripGo — репозиторий для лабораторных работ

## Лабораторная работа 1: Trip Service

Микросервис управления поездками на Go (PostgreSQL, chi, pgxpool, squirrel).

### Инструкция по запуску

1. Запустить локальный кластер и окружение:
   ```bash
   tripgoctl cluster start
   tripgoctl environment start
   ```
2. Применить миграции базы данных:
   ```bash
   make migrate
   ```
3. Запустить сервис:
   ```bash
   make run
   ```

### Переменные окружения (.env)

| Переменная | Описание | Пример |
|---|---|---|
| `HTTP_ADDR` | Адрес и порт HTTP-сервера | `:8080` |
| `LOG_LEVEL` | Уровень логирования | `info` |
| `SHUTDOWN_TIMEOUT` | Таймаут плавного выключения | `10s` |
| `DATABASE_URL` | Строка подключения к PostgreSQL | `postgres://...` |
| `DATABASE_MAX_CONNS` | Максимум соединений в пуле | `10` |
| `DATABASE_MIN_CONNS` | Минимум соединений в пуле | `2` |
| `DATABASE_MAX_CONN_LIFETIME` | Время жизни соединения | `30m` |
| `DATABASE_CONNECT_TIMEOUT` | Таймаут на подключение к БД | `5s` |
| `DATABASE_QUERY_TIMEOUT` | Таймаут на выполнение запроса | `3s` |

### Решения

1. **Уровень изоляции транзакций:**
   Выбран `Read Committed` (по умолчанию в PostgreSQL). Он обеспечивает максимальную производительность без избыточных блокировок. Защита от создания дубликатов поездок для активного водителя обеспечивается на уровне базы через уникальный частичный индекс, а защита от гонки при завершении поездки — атомарным `UPDATE ... WHERE status = 'active'`.

2. **Менеджер транзакций (`TxManager`):**
   Реализован через контекст (`context.WithValue`). Метод `Do` открывает транзакцию, обогащает контекст и передает его в функцию. Репозиторий достает исполнителя через `ctx.Value`. При успехе вызывается `Commit`, при ошибке или панике — `Rollback`. Вложенный `Do` проверяет наличие транзакции в контексте и переиспользует её.

3. **Запрет двух активных поездок на одного водителя:**
   Обеспечен частичным уникальным индексом в схеме PostgreSQL:
   ```sql
   CREATE UNIQUE INDEX idx_trips_driver_active ON trips (driver_id) WHERE status = 'active';
   ```
   Ошибка `23505` (`unique_violation`) перехватывается в репозитории и мапится в доменную ошибку `ErrDriverBusy` (отдаётся клиенту как `409 driver_busy`).

4. **Идемпотентность:**
   Реализована через отдельную таблицу `trip_idempotency_keys` с хранением `Idempotency-Key` и `SHA-256` хэша тела запроса. Повторный запрос с тем же ключом и тем же телом возвращает `200 OK` и ранее созданную поездку. Тот же ключ с измененным телом возвращает `409 idempotency_conflict`.
   * **Срок действия ключа:** 24 часа.
   * **Реализация истечения:**
      1. При проверке ключа учитывается временной интервал: `created_at >= now() - interval '24 hours'`. Ключи старше 24 часов считаются недействительными.
      2. При сохранении используется конструкция `ON CONFLICT (id) DO UPDATE`, позволяющая безопасно перезаписать истёкший ключ новой поездкой без конфликта первичных ключей.
      3. Для предотвращения гонки между одновременными запросами с одним ключом применяется транзакционная блокировка `pg_advisory_xact_lock`.

5. **Многостадийная сборка:**
   Итоговый Docker-образ собран на базе `gcr.io/distroless/static-debian12` и запускается от непривилегированного пользователя `nonroot`.
   * **Размер итогового образа:** `22.8 MB`.
   #### 1. Сборка образа
   ```bash
   docker build -t trip-service:latest -f deploy/Dockerfile .
   ```

   #### 2. Запуск контейнера рядом с локальным PostgreSQL
   ```bash
   docker run --rm -d \
   --name trip-service-app \
   -p 8080:8080 \
   --env-file .env \
   -e DATABASE_URL="postgres://tripgo:tripgo@host.docker.internal:21032/tripgo?sslmode=disable" \
   trip-service:latest
   ```

---

## Лабораторная работа 3: Опрос устаревших поездок

### Конфигурация

| Переменная | По умолчанию | Описание |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | `30s` | Период тикера сканера и минимальная пауза между повторными запросами координаты |
| `POSITION_STALE_AFTER` | `60s` | Порог тишины после `last_position_at` (или `started_at`, если координат ещё не было) |
| `POSITION_WORKERS` | `4` | Фиксированное количество горутин-воркеров |
| `POSITION_QUEUE_SIZE` | `100` | Ёмкость буферизованного канала очереди |
| `PUSH_HTTP_URL` | — | Базовый URL Push Service (обязательная переменная) |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут одного HTTP-запроса в Push Service |

### Поведение при исчерпании очереди и отмене

- **Переполнение очереди**: сканер использует неблокирующий `select` при записи в канал. Если очередь на `POSITION_QUEUE_SIZE` заполнена, новая задача не ставится и не блокирует сканер: поездка снимается из `pending`, инкрементируется счётчик `tripgo.stale_checks{result="dropped"}` и пишется лог уровня `Warn`. Поездка не теряется — она по-прежнему остаётся без свежих координат в БД и попадёт в выборку на следующем тике.
- **Дедупликация и отмена**: множество `pending` (`tripID -> поколение`) под мьютексом не даёт поставить одну поездку в очередь дважды. Если клиент прислал координату, пока задача ждала в канале, `Cancel(tripID)` удаляет поездку из `pending`, и воркер при обработке отбрасывает задачу с метрикой `tripgo.position_requests{result="cancelled"}`, не делая лишний вызов в Push Service.
- **Корректная остановка (Graceful Shutdown)**: 1) остановка HTTP-сервера → 2) остановка сканера (новые задачи не создаются) → 3) закрытие канала очереди и доработка накопленных задач воркерами в пределах `SHUTDOWN_TIMEOUT` → 4) закрытие HTTP-клиента Push Service, пула PostgreSQL и экспортёров телеметрии.

### Проверка тестов

```bash
go test -race ./...
make test-integration
make lint
```

## Лабораторная работа 4: gRPC и события

Сервис получил внешний gRPC-транспорт, переведённый на gRPC клиент Push Service и событийную интеграцию с Redpanda/Kafka (`franz-go`).

### 1. Перевод Push Service с HTTP на gRPC

- Пакет `internal/gateway/push` переписан на вызов `tripgo.push.v1.PushService/SendPush` по `PUSH_GRPC_ADDR` с таймаутом `PUSH_REQUEST_TIMEOUT`.
- Подключён `otelgrpc.NewClientHandler` для проброса `W3C TraceContext` в метаданных gRPC; длительность клиентских вызовов пишется в `rpc.client.duration` (атрибуты `rpc.method`, `rpc.grpc.status_code`).
- Слои `internal/usecase` и `internal/worker` при этом **не менялись** — пул воркеров продолжает работать через тот же интерфейс `pusher`.

### 2. gRPC-сервер `TripService`

Поднимается на `GRPC_ADDR` (по умолчанию `:9091`) параллельно с HTTP-сервером, переиспользуя те же usecase-сценарии:

- `CreateTrip`
- `GetTrip`
- `FinishTrip`
- `AddPosition`
- `ListPositions`
- Системные сервисы: `grpc.health.v1.Health` и gRPC Server Reflection (`reflection`).

#### Маппинг доменных ошибок в gRPC-коды

| Доменная ошибка | gRPC-код | Комментарий |
|---|---|---|
| `*domain.ValidationError` | `InvalidArgument` | Невалидный UUID, координаты вне диапазона, отрицательная цена |
| `domain.ErrTripNotFound` | `NotFound` | Поездка не найдена |
| `domain.ErrTripCompleted` | `FailedPrecondition` | Операция запрещена для завершённой поездки |
| `domain.ErrDriverBusy` | `AlreadyExists` | У водителя уже есть активная поездка |
| `domain.ErrIdempotencyConflict` | `AlreadyExists` | Конфликт ключа идемпотентности |
| Прочие ошибки / паника | `Internal` | Внутренние детали скрыты от клиента, ошибка/стек пишутся в лог |

### 3. Kafka / Redpanda: Producer, Consumer и DLQ

#### Топики и контракты

| Назначение | Топик | Ключ | Заголовки |
|---|---|---|---|
| Событие завершения поездки | `trip.events.v1` | `trip_id` | `event_type=trip.completed`, `event_id`, `content-type: application/json`, trace-контекст |
| Команда создания поездки | `trip.commands.v1` | `driver_id` | `content-type: application/json` |
| Dead Letter Queue | `trip.commands.v1.dlq` | исходный ключ | `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |


### 4. Переменные окружения

| Переменная | По умолчанию | Описание |
|---|---|---|
| `GRPC_ADDR` | `:9091` | Адрес и порт gRPC-сервера |
| `PUSH_GRPC_ADDR` | — | Адрес gRPC-сервера Push Service |
| `BROKER_BROKERS` | `localhost:19092` | Список брокеров Kafka через запятую |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` | Топик исходящих событий |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` | Топик входящих команд |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` | Топик DLQ для невалидных команд |
| `CONSUMER_GROUP` | `trip-service` | Имя consumer-группы |
| `BROKER_PUBLISH_TIMEOUT` | `3s` | Таймаут синхронной публикации в брокер |
