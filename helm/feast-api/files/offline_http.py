import os
from typing import Annotated

import pandas as pd
from fastapi import FastAPI, HTTPException
from feast import FeatureStore
from feast.errors import FeastObjectNotFoundException
from pydantic import AwareDatetime, BaseModel, Field, StringConstraints


class HistoricalEntity(BaseModel):
    pulocationid: int = Field(examples=[43])
    taxi_type: str = Field(examples=["green_taxi"])
    event_timestamp: AwareDatetime = Field(examples=["2025-11-07T16:20:10Z"])


FeatureReference = Annotated[
    str, StringConstraints(pattern=r"^[^:\s]+:[^:\s]+$")
]


class HistoricalFeaturesRequest(BaseModel):
    features: list[FeatureReference] = Field(
        min_length=1, examples=[["taxi_zone_window_features:demand_per_zone"]]
    )
    entities: list[HistoricalEntity] = Field(min_length=1)
    full_feature_names: bool = False


class HistoricalFeaturesResponse(BaseModel):
    results: list[dict[str, bool | int | float | str | AwareDatetime | None]]


app = FastAPI(
    title="Feast Offline API",
    redoc_url=None,
    swagger_ui_oauth2_redirect_url=None,
)


@app.get("/health", include_in_schema=False)
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/get-historical-features", response_model=HistoricalFeaturesResponse)
def get_historical_features(
    request: HistoricalFeaturesRequest,
) -> HistoricalFeaturesResponse:
    """Retrieve point-in-time feature values for timestamped taxi entities."""
    entities = pd.DataFrame([entity.model_dump() for entity in request.entities])
    entities["event_timestamp"] = pd.to_datetime(entities["event_timestamp"], utc=True)
    store = FeatureStore(repo_path=os.environ["FEAST_REPO_PATH"])

    try:
        retrieval = store.get_historical_features(
            entity_df=entities,
            features=request.features,
            full_feature_names=request.full_feature_names,
        )
    except (FeastObjectNotFoundException, KeyError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error

    features = retrieval.to_df()
    features["event_timestamp"] = pd.to_datetime(features["event_timestamp"], utc=True)
    rows = features.astype(object).where(features.notna(), None).to_dict(orient="records")
    return HistoricalFeaturesResponse(results=rows)
