from pydantic import BaseModel, Field
from typing import Literal


class CustomerContext(BaseModel):
    customer_id: str
    segment: str | None = None
    region: str | None = None
    last_actions: list[str] = Field(default_factory=list)
    free_text: str | None = None


class RecommendationRequest(BaseModel):
    context: CustomerContext
    filters: dict[str, str | int | float | bool] = Field(default_factory=dict)


class RecommendationItem(BaseModel):
    item_id: str
    score: float
    reason: str


class RecommendationResponse(BaseModel):
    customer_id: str
    recommendations: list[RecommendationItem]
    source: str


class ItemPayload(BaseModel):
    item_id: str
    title: str
    description: str
    tags: list[str] = Field(default_factory=list)
    metadata: dict[str, str | int | float | bool] = Field(default_factory=dict)


class IngestRequest(BaseModel):
    items: list[ItemPayload]


class OnlineFeaturesUpsertRequest(BaseModel):
    customer_id: str
    features: dict[str, str | int | float | bool]


class ResetWatermarksRequest(BaseModel):
    scope: Literal['offers', 'features', 'all'] = 'all'
