import json
from datetime import datetime, timezone

import httpx
import redis.asyncio as redis
from tenacity import retry, stop_after_attempt, wait_exponential

from app.core.config import settings


class OpenAILimitError(RuntimeError):
    pass


class OpenAIClient:
    def __init__(self) -> None:
        self.base_url = 'https://api.openai.com/v1'
        self.headers = {
            'Authorization': f'Bearer {settings.openai_api_key}',
            'Content-Type': 'application/json',
        }
        self.timeout = settings.request_timeout_sec
        self.client = httpx.AsyncClient(timeout=self.timeout)
        self.redis = redis.from_url(settings.redis_url, decode_responses=True)

    @staticmethod
    def _today_key() -> str:
        return datetime.now(timezone.utc).strftime('%Y%m%d')

    async def _check_limits(self, kind: str, max_rpm: int, daily_limit: int) -> None:
        now = datetime.now(timezone.utc)
        minute_key = now.strftime('%Y%m%d%H%M')

        rpm_key = f'openai:{kind}:rpm:{minute_key}'
        day_key = f'openai:{kind}:daily:{self._today_key()}'

        rpm = await self.redis.incr(rpm_key)
        if rpm == 1:
            await self.redis.expire(rpm_key, 120)

        daily = await self.redis.incr(day_key)
        if daily == 1:
            await self.redis.expire(day_key, 172800)

        if rpm > max_rpm:
            raise OpenAILimitError(f'openai {kind} rpm limit exceeded: {rpm}>{max_rpm}')
        if daily > daily_limit:
            raise OpenAILimitError(f'openai {kind} daily limit exceeded: {daily}>{daily_limit}')

    @retry(wait=wait_exponential(min=0.3, max=2), stop=stop_after_attempt(3))
    async def embed(self, text: str) -> list[float]:
        payload = {
            'model': settings.openai_embed_model,
            'input': text,
        }

        if settings.embed_provider == 'lmstudio':
            payload['model'] = settings.lmstudio_embed_model
            r = await self.client.post(settings.lmstudio_embed_url, json=payload)
            r.raise_for_status()
            data = r.json()
            return data['data'][0]['embedding']

        if not settings.openai_enabled:
            raise OpenAILimitError('openai disabled')
        await self._check_limits('embed', settings.openai_embed_max_rpm, settings.openai_embed_daily_limit)

        r = await self.client.post(f'{self.base_url}/embeddings', headers=self.headers, json=payload)
        r.raise_for_status()
        data = r.json()
        return data['data'][0]['embedding']

    @retry(wait=wait_exponential(min=0.3, max=2), stop=stop_after_attempt(2))
    async def rerank(self, query: str, candidates: list[dict]) -> list[tuple[str, float, str]]:
        if not candidates:
            return []
        if not settings.openai_enabled:
            raise OpenAILimitError('openai disabled')
        await self._check_limits('chat', settings.openai_chat_max_rpm, settings.openai_chat_daily_limit)

        short = [
            {
                'item_id': c['item_id'],
                'title': c.get('title', ''),
                'description': c.get('description', '')[:280],
            }
            for c in candidates
        ]
        prompt = (
            'Ты рекомендательный ранкер для CRM. '
            'Отдай JSON массив объектов вида {item_id, score_0_1, reason}. '
            'Учитывай релевантность к запросу клиента и бизнес-контекст. '
            f'Контекст клиента: {query}. '
            f'Кандидаты: {short}'
        )

        payload = {
            'model': settings.openai_chat_model,
            'temperature': 0,
            'response_format': {'type': 'json_object'},
            'messages': [
                {'role': 'system', 'content': 'Отвечай только валидным JSON.'},
                {'role': 'user', 'content': prompt},
            ],
        }

        r = await self.client.post(f'{self.base_url}/chat/completions', headers=self.headers, json=payload)
        r.raise_for_status()
        content = r.json()['choices'][0]['message']['content']

        obj = json.loads(content)
        ranked = []
        for row in obj.get('items', []):
            ranked.append((str(row['item_id']), float(row['score_0_1']), str(row.get('reason', ''))))
        return ranked
