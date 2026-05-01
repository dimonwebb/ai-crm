import json

import redis.asyncio as redis

from app.core.config import settings
from app.services.qdrant_client import QdrantService


class OpsService:
    def __init__(self) -> None:
        self.redis = redis.from_url(settings.redis_url, decode_responses=True)
        self.qdrant = QdrantService()

    async def get_watermarks(self) -> dict[str, str | None]:
        keys = [
            'poller:offers:updated_at',
            'poller:offers:last_id',
            'poller:features:updated_at',
            'poller:features:last_id',
        ]
        vals = await self.redis.mget(keys)
        return {k: v for k, v in zip(keys, vals)}

    async def reset_watermarks(self, scope: str) -> dict[str, int | str]:
        if scope == 'offers':
            keys = ['poller:offers:updated_at', 'poller:offers:last_id']
        elif scope == 'features':
            keys = ['poller:features:updated_at', 'poller:features:last_id']
        else:
            keys = [
                'poller:offers:updated_at',
                'poller:offers:last_id',
                'poller:features:updated_at',
                'poller:features:last_id',
            ]

        deleted = await self.redis.delete(*keys)
        return {'scope': scope, 'deleted_keys': int(deleted)}

    async def get_qdrant_count(self) -> dict[str, int | str]:
        count = await self.qdrant.client.count(
            collection_name=settings.qdrant_collection,
            exact=True,
        )
        return {'collection': settings.qdrant_collection, 'count': int(count.count)}

    async def get_poller_last_cycle(self) -> dict:
        raw = await self.redis.get('poller:last_cycle')
        err = await self.redis.get('poller:last_error')
        return {
            'last_cycle': json.loads(raw) if raw else None,
            'last_error': json.loads(err) if err else None,
        }
