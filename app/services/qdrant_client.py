from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

from app.core.config import settings


class QdrantService:
    def __init__(self) -> None:
        self.client = AsyncQdrantClient(url=settings.qdrant_url, timeout=settings.qdrant_timeout_sec)
        self.collection = settings.qdrant_collection

    async def ensure_collection(self, vector_size: int) -> None:
        collections = await self.client.get_collections()
        names = {c.name for c in collections.collections}
        if self.collection not in names:
            await self.client.create_collection(
                collection_name=self.collection,
                vectors_config=VectorParams(size=vector_size, distance=Distance.COSINE),
            )
            return

        info = await self.client.get_collection(self.collection)
        current_size = info.config.params.vectors.size
        if current_size != vector_size:
            # Recreate collection when embedding dimensionality changes
            # (e.g. switching from OpenAI 1536 to local bge-m3 1024).
            await self.client.recreate_collection(
                collection_name=self.collection,
                vectors_config=VectorParams(size=vector_size, distance=Distance.COSINE),
            )

    async def upsert_batch(self, points: list[PointStruct]) -> None:
        if points:
            await self.client.upsert(collection_name=self.collection, points=points, wait=True)

    async def search(self, query_vector: list[float], limit: int, filters: dict) -> list:
        qfilter = None
        if filters:
            from qdrant_client.models import FieldCondition, Filter, MatchValue
            qfilter = Filter(
                must=[FieldCondition(key=k, match=MatchValue(value=v)) for k, v in filters.items()]
            )

        return await self.client.search(
            collection_name=self.collection,
            query_vector=query_vector,
            query_filter=qfilter,
            limit=limit,
            with_payload=True,
        )
