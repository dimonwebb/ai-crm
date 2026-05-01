import json
import logging

from aiokafka import AIOKafkaProducer

from app.core.config import settings

logger = logging.getLogger(__name__)


class KafkaBus:
    def __init__(self) -> None:
        self.enabled = settings.kafka_enabled
        self.bootstrap = settings.kafka_bootstrap_servers
        self.producer: AIOKafkaProducer | None = None
        self._started = False

    async def start(self) -> None:
        if not self.enabled or self._started:
            return
        if self.producer is None:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=True).encode('utf-8'),
                acks='all',
                compression_type='gzip',
                linger_ms=20,
            )
        await self.producer.start()
        self._started = True

    async def safe_start(self) -> bool:
        if not self.enabled:
            return False
        try:
            await self.start()
            return True
        except Exception as e:
            logger.warning('Kafka start failed: %s', e)
            self._started = False
            return False

    async def stop(self) -> None:
        if self.enabled and self._started and self.producer is not None:
            await self.producer.stop()
            self._started = False

    async def publish_ingest_items(self, items: list[dict]) -> int:
        await self.start()
        payload = {'items': items}
        if self.producer is None:
            raise RuntimeError('kafka producer not initialized')
        await self.producer.send_and_wait(settings.kafka_ingest_topic, payload)
        return len(items)

    async def publish_features_upsert(self, customer_id: str, features: dict) -> None:
        await self.start()
        payload = {'customer_id': customer_id, 'features': features}
        if self.producer is None:
            raise RuntimeError('kafka producer not initialized')
        await self.producer.send_and_wait(settings.kafka_features_topic, payload)
