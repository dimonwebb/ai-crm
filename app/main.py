from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import ORJSONResponse

from app.api.routes import kafka_bus, router
from app.core.config import settings


@asynccontextmanager
async def lifespan(_: FastAPI):
    if settings.kafka_enabled:
        await kafka_bus.safe_start()
    yield
    if settings.kafka_enabled:
        await kafka_bus.stop()


app = FastAPI(title=settings.app_name, default_response_class=ORJSONResponse, lifespan=lifespan)
app.include_router(router)
