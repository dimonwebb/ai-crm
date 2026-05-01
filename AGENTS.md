# AGENTS — Состояние Работ

Дата фиксации: 2026-05-01

## Цель
Собран MVP RecSys для CRM:
- FastAPI API
- RAG через Qdrant
- Kafka ingestion pipeline
- Feature Store слой через Redis
- Регулярный pull из Postgres (без WAL)
- Локальные embeddings через LM Studio (`bge-m3`)

## Что реализовано
1. API и сервисы
- `POST /recommend`, `POST /ingest`, `POST /features/upsert`, `GET /healthz`
- Файлы: `app/api/routes.py`, `app/services/recsys.py`

2. Инфраструктурный pipeline
- `poller`: читает Postgres (`crm.offer_embeddings_source`, `crm.customer_features`) и шлет в Kafka
- `worker`: читает Kafka, пишет офферы в Qdrant и фичи в Redis
- Файлы: `app/workers/db_poller.py`, `app/workers/kafka_consumer.py`

3. Локальные embeddings
- Добавлен переключатель `EMBED_PROVIDER=lmstudio|openai`
- Для `lmstudio` embeddings идут на `http://host.docker.internal:1234/v1/embeddings`
- Файл: `app/services/openai_client.py`

4. Ограничение расходов OpenAI
- Лимиты `RPM` и `daily` для OpenAI chat/embed через Redis-счетчики
- Файл: `app/services/openai_client.py`

5. Исправления критичных багов
- Qdrant `point.id`: заменен на детерминированный `uint64` (hash item_id)
- Ошибка размерности векторов (1536 vs 1024):
  - добавлена авто-пересборка коллекции при смене embedding размерности
  - файл: `app/services/qdrant_client.py`
- Потеря записей в poller при одинаковом `updated_at`:
  - курсор изменен на `(updated_at, last_id)`
  - файл: `app/workers/db_poller.py`

6. Данные в Postgres
- Созданы и заполнены таблицы CRM (seed)
- Диверсифицирован каталог офферов для осмысленного retrieval
- Файлы: `sql_seed_crm.sql`, `sql_diversify_offers.sql`

## Текущая конфигурация запуска
- Docker-сервисы: `app`, `worker`, `poller`
- Внешний API порт: `8189 -> 8080`
- Внешние зависимости (локально на хосте):
  - Kafka `host.docker.internal:9092`
  - Redis `host.docker.internal:6379`
  - Qdrant `host.docker.internal:6333`
  - Postgres `host.docker.internal:5434`
  - LM Studio embeddings `host.docker.internal:1234`

## Статус проверок (последние)
- `POST /recommend` возвращает `200` и непустые рекомендации
- В логах `worker` есть успешные запросы к LM Studio embeddings (`HTTP 200`)
- В логах `worker` есть успешный `PUT ... /collections/crm_items/points`
- Qdrant `points/count` зафиксирован как растущий в процессе backfill:
  - 500 -> 949 -> 1849

## Операционные команды (кратко)
- Проверка API:
  - `curl -sS http://127.0.0.1:8189/healthz`
- Проверка точек в Qdrant:
  - `curl -sS http://127.0.0.1:8189/ops/qdrant/count`
- Проверка watermark/cycle:
  - `curl -sS http://127.0.0.1:8189/ops/watermarks`
  - `curl -sS http://127.0.0.1:8189/ops/poller/last-cycle`
- Сброс watermark для полного backfill:
  - `curl -sS -X POST http://127.0.0.1:8189/ops/watermarks/reset -H "Content-Type: application/json" -d '{"scope":"all"}'`
- Логи pipeline:
  - `docker compose logs --no-color --since=2m poller worker`

## Где смотреть подробную диагностику
Подробный runbook и все `curl`/`docker` проверки описаны в `README.md`.
