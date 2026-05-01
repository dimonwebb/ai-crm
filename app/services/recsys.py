import asyncio
import hashlib

from qdrant_client.models import PointStruct

from app.core.config import settings
from app.models.schemas import CustomerContext, ItemPayload, RecommendationItem
from app.services.cache import RedisCache
from app.services.feature_store import FeatureStoreService
from app.services.openai_client import OpenAIClient
from app.services.qdrant_client import QdrantService


class RecommendationService:
    def __init__(self) -> None:
        self.openai = OpenAIClient()
        self.qdrant = QdrantService()
        self.cache = RedisCache()
        self.feature_store = FeatureStoreService()

    @staticmethod
    def _context_to_text(ctx: CustomerContext) -> str:
        actions = ', '.join(ctx.last_actions)
        return (
            f'customer_id={ctx.customer_id}; segment={ctx.segment}; region={ctx.region}; '
            f'last_actions={actions}; free_text={ctx.free_text}'
        )

    @staticmethod
    def _item_to_text(item: ItemPayload) -> str:
        tags = ', '.join(item.tags)
        return f'title={item.title}; description={item.description}; tags={tags}'

    @staticmethod
    def _to_qdrant_point_id(raw_id: str) -> int:
        # Qdrant accepts only uint64 or UUID as point id.
        digest = hashlib.sha256(raw_id.encode('utf-8')).digest()
        return int.from_bytes(digest[:8], byteorder='big', signed=False)

    async def ingest(self, items: list[ItemPayload]) -> int:
        if not items:
            return 0

        semaphore = asyncio.Semaphore(16)

        async def embed_item(item: ItemPayload) -> list[float]:
            async with semaphore:
                return await self.openai.embed(self._item_to_text(item))

        vectors = await asyncio.gather(*(embed_item(item) for item in items))
        first_vec = vectors[0]
        await self.qdrant.ensure_collection(len(first_vec))

        points: list[PointStruct] = [
            PointStruct(
                id=self._to_qdrant_point_id(item.item_id),
                vector=vectors[idx],
                payload={
                    'item_id': item.item_id,
                    'title': item.title,
                    'description': item.description,
                    'tags': item.tags,
                    **item.metadata,
                },
            )
            for idx, item in enumerate(items)
        ]

        await self.qdrant.upsert_batch(points)
        return len(points)

    async def recommend(self, ctx: CustomerContext, filters: dict) -> tuple[list[RecommendationItem], str]:
        cache_key = self.cache.make_key({'ctx': ctx.model_dump(), 'filters': filters})
        cached = await self.cache.get(cache_key)
        if cached:
            return [RecommendationItem(**x) for x in cached['recommendations']], 'cache'

        context_text = self._context_to_text(ctx)
        online_features = await self.feature_store.get_online_features(ctx.customer_id)
        query = self.feature_store.merge_context_with_features(context_text, online_features)

        query_vec = await self.openai.embed(query)
        hits = await self.qdrant.search(query_vec, settings.recommendation_top_k, filters)

        candidates = []
        for h in hits:
            p = h.payload or {}
            candidates.append(
                {
                    'item_id': p.get('item_id', str(h.id)),
                    'title': p.get('title', ''),
                    'description': p.get('description', ''),
                    'score': float(h.score),
                }
            )

        if not settings.enable_llm_rerank:
            recs = [
                RecommendationItem(item_id=c['item_id'], score=c['score'], reason='vector_similarity')
                for c in candidates[: settings.final_top_n]
            ]
            await self.cache.set(cache_key, {'recommendations': [x.model_dump() for x in recs]}, settings.cache_ttl_sec)
            return recs, 'vector'

        try:
            reranked = await self.openai.rerank(query, candidates)
            if not reranked:
                raise ValueError('empty rerank')

            recs = [
                RecommendationItem(item_id=item_id, score=score, reason=reason or 'llm_rerank')
                for item_id, score, reason in reranked[: settings.final_top_n]
            ]
            source = 'llm_rerank'
        except Exception:
            recs = [
                RecommendationItem(item_id=c['item_id'], score=c['score'], reason='vector_fallback')
                for c in candidates[: settings.final_top_n]
            ]
            source = 'vector_fallback'

        await self.cache.set(cache_key, {'recommendations': [x.model_dump() for x in recs]}, settings.cache_ttl_sec)
        return recs, source
