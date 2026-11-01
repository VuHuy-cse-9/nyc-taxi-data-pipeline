"""Taxi-zone demand forecasting API backed by Feast online features."""

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import joblib
import pandas as pd
from fastapi import FastAPI, HTTPException
from feast import FeatureStore
from pydantic import BaseModel, Field

REPO_PATH = Path(os.getenv("FEAST_REPO_PATH", "/app/feature_repo"))
CONFIG_PATH = Path(
    os.getenv("FEAST_CONFIG_PATH", str(REPO_PATH / "feature_store.dev.yaml"))
)
MODEL_PATH = Path(
    os.getenv("DEMAND_MODEL_PATH", "/app/models/demand_forecaster.joblib")
)
FEATURES = [
    "taxi_zone_window_features:feature_timestamp_ms",
    "taxi_zone_window_features:demand_per_zone",
    "taxi_zone_window_features:fleet_composition_per_zone",
    "taxi_zone_window_features:netflow_in",
    "taxi_zone_window_features:netflow_out",
    "taxi_zone_window_features:trip_avg_speed_mph",
    "taxi_zone_window_features:trip_min_speed_mph",
    "taxi_zone_window_features:trip_max_speed_mph",
    "taxi_zone_window_features:trip_stddev_speed_mph",
    "taxi_zone_window_features:trip_percentile_25_speed_mph",
    "taxi_zone_window_features:trip_percentile_75_speed_mph",
    "taxi_zone_window_features:trip_median_speed_mph",
]
FEATURE_COLUMNS = [name.split(":", 1)[1] for name in FEATURES]
app = FastAPI(title="Taxi Demand Forecast API", version="1.0.0")
_feature_store = None
_model = None


class ForecastRequest(BaseModel):
    pulocationid: int = Field(gt=0)
    taxi_type: Literal["green_taxi", "yellow_taxi", "fore_hire_vehicle"]
    horizon_minutes: int = Field(default=5, ge=1, le=10)


class ForecastResponse(BaseModel):
    pulocationid: int
    taxi_type: str
    horizon_minutes: int
    predicted_rides: float
    feature_timestamp: datetime
    method: str


def get_store() -> FeatureStore:
    global _feature_store
    if _feature_store is None:
        _feature_store = FeatureStore(
            repo_path=str(REPO_PATH), fs_yaml_file=CONFIG_PATH
        )
    return _feature_store


def get_model():
    global _model
    if _model is None and MODEL_PATH.is_file():
        _model = joblib.load(MODEL_PATH)
    return _model


@app.get("/healthz")
def healthz():
    return {"status": "ok", "model_loaded": MODEL_PATH.is_file()}


@app.post("/forecast", response_model=ForecastResponse)
def forecast(request: ForecastRequest) -> ForecastResponse:
    try:
        result = get_store().get_online_features(
            features=FEATURES,
            entity_rows=[
                {
                    "pulocationid": request.pulocationid,
                    "taxi_type": request.taxi_type,
                }
            ],
        ).to_df()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Feature store unavailable: {exc}") from exc

    if result.empty or pd.isna(result.iloc[0].get("taxi_zone_window_features__demand_per_zone")):
        raise HTTPException(
            status_code=404,
            detail="No online features for this pickup zone and taxi type. Check materializer status.",
        )

    row = result.iloc[0]
    values = {name: row.get(f"taxi_zone_window_features__{name}") for name in FEATURE_COLUMNS}
    timestamp_ms = values.get("feature_timestamp_ms")
    if pd.isna(timestamp_ms):
        raise HTTPException(status_code=404, detail="Feature timestamp is unavailable")

    model = get_model()
    if model is not None:
        model_input = pd.DataFrame(
            [{**values, "horizon_minutes": request.horizon_minutes}]
        )
        predicted_rides = float(model.predict(model_input)[0])
        method = "trained_model"
    else:
        # demand_per_zone is a sliding 10-second count. This extrapolates its
        # recent rate and is only a bootstrap until the DS-trained model exists.
        predicted_rides = float(values["demand_per_zone"] or 0) * 6 * request.horizon_minutes
        method = "recent_rate_fallback"

    return ForecastResponse(
        pulocationid=request.pulocationid,
        taxi_type=request.taxi_type,
        horizon_minutes=request.horizon_minutes,
        predicted_rides=max(0.0, predicted_rides),
        feature_timestamp=datetime.fromtimestamp(float(timestamp_ms) / 1000, tz=timezone.utc),
        method=method,
    )
