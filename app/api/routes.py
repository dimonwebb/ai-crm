from fastapi import APIRouter, HTTPException

from app.core.config import settings
from app.models.schemas import (
    IngestRequest,
    OnlineFeaturesUpsertRequest,
    RecommendationRequest,
    RecommendationResponse,
    ResetWatermarksRequest,
)
from app.services.feature_store import FeatureStoreService
from app.services.kafka_bus import KafkaBus
from app.services.ops_service import OpsService
from app.services.recsys import RecommendationService

router = APIRouter()
service = RecommendationService()
feature_store = FeatureStoreService()
kafka_bus = KafkaBus()
ops_service = OpsService()


@router.get('/healthz')
async def healthz() -> dict[str, str]:
    return {'status': 'ok'}


@router.post('/ingest')
async def ingest(req: IngestRequest) -> dict[str, int | str]:
    if settings.kafka_enabled:
        try:
            published = await kafka_bus.publish_ingest_items([x.model_dump() for x in req.items])
            return {'inserted': published, 'mode': 'kafka_async'}
        except Exception:
            inserted = await service.ingest(req.items)
            return {'inserted': inserted, 'mode': 'direct_fallback'}

    inserted = await service.ingest(req.items)
    return {'inserted': inserted, 'mode': 'direct'}


@router.post('/features/upsert')
async def upsert_features(req: OnlineFeaturesUpsertRequest) -> dict[str, str]:
    if settings.kafka_enabled:
        try:
            await kafka_bus.publish_features_upsert(req.customer_id, req.features)
            return {'status': 'queued'}
        except Exception:
            await feature_store.upsert_online_features(req.customer_id, req.features)
            return {'status': 'direct_fallback'}

    await feature_store.upsert_online_features(req.customer_id, req.features)
    return {'status': 'ok'}


@router.post('/recommend', response_model=RecommendationResponse)
async def recommend(req: RecommendationRequest) -> RecommendationResponse:
    try:
        recs, source = await service.recommend(req.context, req.filters)
        return RecommendationResponse(
            customer_id=req.context.customer_id,
            recommendations=recs,
            source=source,
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@router.get('/ops/watermarks')
async def ops_watermarks() -> dict[str, str | None]:
    return await ops_service.get_watermarks()


@router.post('/ops/watermarks/reset')
async def ops_reset_watermarks(req: ResetWatermarksRequest) -> dict[str, int | str]:
    return await ops_service.reset_watermarks(req.scope)


@router.get('/ops/qdrant/count')
async def ops_qdrant_count() -> dict[str, int | str]:
    return await ops_service.get_qdrant_count()


@router.get('/ops/poller/last-cycle')
async def ops_poller_last_cycle() -> dict:
    return await ops_service.get_poller_last_cycle()
