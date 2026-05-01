# CRM RecSys MVP

## FastAPI + RAG + Qdrant + Kafka + LM Studio
MVP рекомендательной системы для CRM с асинхронным ingestion-пайплайном.

Компоненты:
- `app` (FastAPI): API выдачи рекомендаций и служебные endpoint'ы.
- `worker` (Kafka consumer): обрабатывает события ingestion и пишет в Qdrant/Redis.
- `poller` (DB poller): регулярно читает данные из Postgres и отправляет события в Kafka.
- `Qdrant`: векторный индекс офферов.
- `Redis`: кэш рекомендаций, online features, watermark'и poller и лимиты OpenAI.
- `Kafka`: транспорт между источниками данных и обработчиком.
- `LM Studio` (локально): embeddings модель (`bge-m3`) через OpenAI-compatible endpoint.

## Общая схема работы
1. `poller` читает Postgres таблицы:
- `crm.offer_embeddings_source` -> публикует батчи в Kafka topic `crm.ingest.items`.
- `crm.customer_features` -> публикует события в Kafka topic `crm.features.upsert`.

2. `worker` читает Kafka:
- Для `crm.ingest.items`:
- строит embeddings (LM Studio или OpenAI, в зависимости от `EMBED_PROVIDER`),
- upsert в Qdrant коллекцию `crm_items`.
- Для `crm.features.upsert`:
- пишет online features в Redis по ключу `features:<customer_id>`.

3. `app` на `POST /recommend`:
- берет контекст клиента + online features из Redis,
- делает retrieval в Qdrant,
- опционально делает LLM rerank,
- кэширует ответ в Redis.

## Важные зависимости и от чего зависит результат
Качество рекомендаций зависит от:
- качества офферов в `crm.offer_embeddings_source` (title/description/tags/metadata),
- актуальности `customer_features`,
- полноты загрузки офферов в Qdrant,
- выбранной embedding-модели. 

Скорость зависит от:
- размера батча poller (`POLLER_BATCH_SIZE`),
- интервала poller (`POLLER_INTERVAL_SEC`),
- скорости LM Studio embedding endpoint,
- latency Redis/Qdrant/Kafka.

Стоимость OpenAI зависит от:
- `ENABLE_LLM_RERANK` и трафика `/recommend`,
- лимитов `OPENAI_*`.

## Локальные адреса
- API: `http://127.0.0.1:8189`
- Qdrant: `http://host.docker.internal:6333`
- Redis: `host.docker.internal:6379`
- Kafka: `host.docker.internal:9092`
- Postgres: `host.docker.internal:5434`
- LM Studio embeddings: `http://host.docker.internal:1234/v1/embeddings`

## Запуск
```bash
docker compose up --build -d
```

Проверка состояния контейнеров:
```bash
docker compose ps
```

## Диагностика API
Health:
```bash
curl -sS http://127.0.0.1:8189/healthz
```

Тест рекомендаций:
```bash
curl -sS -X POST http://127.0.0.1:8189/recommend \
  -H "Content-Type: application/json" \
  -d '{
    "context": {
      "customer_id": "c_42",
      "segment": "enterprise",
      "region": "EU",
      "last_actions": ["pricing_view", "demo_request", "email_click"],
      "free_text": "нужны SLA, интеграции и аналитика"
    },
    "filters": {}
  }'
```

Если порт `8189` в окружении недоступен, выполните тот же запрос из контейнера:
```bash
docker compose logs --no-color --tail=80 app
```

## Диагностика инфраструктурного слоя
### Qdrant
Информация о коллекции:
```bash
curl -sS http://host.docker.internal:6333/collections/crm_items
```

Точное число точек:
```bash
curl -sS -X POST http://host.docker.internal:6333/collections/crm_items/points/count \
  -H 'Content-Type: application/json' \
  -d '{"exact": true}'
```

### Kafka/pipeline
Логи poller + worker:
```bash
docker compose logs --no-color --tail=200 poller worker
```

Должны быть признаки:
- `poller`: `Poll done offers=... features=...`
- `worker`: HTTP `200` на `LM Studio /embeddings` и `PUT ... /collections/crm_items/points`.

### Redis
Проверка watermark из контейнера app:
```bash
curl -sS http://127.0.0.1:8189/ops/watermarks
```

Последний цикл poller:
```bash
curl -sS http://127.0.0.1:8189/ops/poller/last-cycle
```

### Postgres
Проверка наличия офферов для ingestion:
```bash
PGPASSWORD=crm psql -h localhost -p 5434 -U crm -d crm -Atc "select count(*), min(updated_at), max(updated_at) from crm.offer_embeddings_source;"
```

## Полезные операционные команды
Принудительный полный backfill (сброс watermark):
```bash
curl -sS -X POST http://127.0.0.1:8189/ops/watermarks/reset \
  -H "Content-Type: application/json" \
  -d '{"scope":"all"}'
```

Сброс только офферов:
```bash
curl -sS -X POST http://127.0.0.1:8189/ops/watermarks/reset \
  -H "Content-Type: application/json" \
  -d '{"scope":"offers"}'
```

После этого следите за логами:
```bash
docker compose logs --no-color --since=2m poller worker
```

## Критичные переменные окружения
- `EMBED_PROVIDER`: `lmstudio` или `openai`.
- `LMSTUDIO_EMBED_URL`: endpoint локальной embedding модели.
- `LMSTUDIO_EMBED_MODEL`: имя модели в LM Studio.
- `OPENAI_*`: параметры rerank/лимитов OpenAI.
- `QDRANT_URL`, `QDRANT_COLLECTION`.
- `KAFKA_*`.
- `CRM_PG_*`.
- `POLLER_INTERVAL_SEC`, `POLLER_BATCH_SIZE`.

## Известные кейсы и как чинить
Ошибка `Vector dimension error`:
- Причина: сменили embedding-модель (например 1536 -> 1024).
- Решение: сервис автоматически пересоздает коллекцию с новой размерностью.

`offers=0`, хотя в БД есть данные:
- Причина: watermark уже на максимальном `updated_at`.
- Решение: сбросить watermark (команда выше) и дождаться backfill.

Точки не растут, но embeddings идут:
- Проверить логи `worker` на `PUT ... /points` и ошибки Qdrant.
- Проверить count в Qdrant отдельным запросом.

API с хоста не отвечает на `8189`:
- Проверять endpoint из контейнера `app` (команда выше).

## API endpoint'ы
- `GET /healthz`
- `POST /ingest`
- `POST /features/upsert`
- `POST /recommend`
- `GET /ops/watermarks`
- `POST /ops/watermarks/reset`
- `GET /ops/qdrant/count`
- `GET /ops/poller/last-cycle`
