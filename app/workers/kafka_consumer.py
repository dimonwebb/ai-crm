import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer

from app.core.config import settings
from app.models.schemas import IngestRequest, OnlineFeaturesUpsertRequest
from app.services.feature_store import FeatureStoreService
from app.services.recsys import RecommendationService

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


async def consume_forever() -> None:
    rec_service = RecommendationService()
    feature_store = FeatureStoreService()

    while True:
        consumer = AIOKafkaConsumer(
            settings.kafka_ingest_topic,
            settings.kafka_features_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_group_id,
            enable_auto_commit=False,
            auto_offset_reset='latest',
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        )

        try:
            await consumer.start()
            logger.info('Kafka consumer started on %s', settings.kafka_bootstrap_servers)

            async for msg in consumer:
                try:
                    if msg.topic == settings.kafka_ingest_topic:
                        req = IngestRequest(**msg.value)
                        await rec_service.ingest(req.items)
                    elif msg.topic == settings.kafka_features_topic:
                        req = OnlineFeaturesUpsertRequest(**msg.value)
                        await feature_store.upsert_online_features(req.customer_id, req.features)
                    await consumer.commit()
                except Exception as e:
                    logger.exception('Message processing failed: %s', e)
                    await asyncio.sleep(1)
        except Exception as e:
            logger.warning('Kafka consumer connection failed, retry in 5s: %s', e)
            await asyncio.sleep(5)
        finally:
            await consumer.stop()


if __name__ == '__main__':
    asyncio.run(consume_forever())
