import json

import redis.asyncio as redis

from app.core.config import settings


class FeatureStoreService:
    def __init__(self) -> None:
        self.redis = redis.from_url(settings.redis_url, decode_responses=True)

    async def get_online_features(self, customer_id: str) -> dict:
        # MVP: online store из Redis.
        # Ключ: features:<customer_id>
        raw = await self.redis.get(f'features:{customer_id}')
        if not raw:
            return {}
        return json.loads(raw)

    async def upsert_online_features(self, customer_id: str, features: dict) -> None:
        await self.redis.set(
            f'features:{customer_id}',
            json.dumps(features, ensure_ascii=True),
            ex=settings.feature_store_ttl_sec,
        )

    @staticmethod
    def merge_context_with_features(context_text: str, features: dict) -> str:
        if not features:
            return context_text
        return f'{context_text}; online_features={features}'
