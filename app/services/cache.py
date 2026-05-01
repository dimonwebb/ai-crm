import hashlib
import json

import redis.asyncio as redis

from app.core.config import settings


class RedisCache:
    def __init__(self) -> None:
        self.client = redis.from_url(settings.redis_url, decode_responses=True)

    @staticmethod
    def make_key(payload: dict) -> str:
        raw = json.dumps(payload, sort_keys=True, ensure_ascii=True)
        return 'rec:' + hashlib.sha256(raw.encode('utf-8')).hexdigest()

    async def get(self, key: str) -> dict | None:
        data = await self.client.get(key)
        return json.loads(data) if data else None

    async def set(self, key: str, val: dict, ttl: int) -> None:
        await self.client.set(key, json.dumps(val, ensure_ascii=True), ex=ttl)
