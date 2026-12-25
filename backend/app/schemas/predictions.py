from datetime import datetime

from pydantic import BaseModel, Field

from app.schemas.common import ORMModel


class PredictionOut(ORMModel):
    model_name: str
    model_version: str
    horizon_h: int
    origin_ts: datetime
    target_ts: datetime
    predicted_volume: float
    pi_low: float | None = None
    pi_high: float | None = None
    actual_volume: int | None = None
    source: str
    created_at: datetime


class PredictRequest(BaseModel):
    horizon_h: int = Field(..., ge=1, le=24, description="Forecast horizon in hours (only trained horizons "
                                                          "are accepted, see GET /predictions/models)")
    origin_ts: datetime | None = Field(None, description="Forecast origin (naive local time). Defaults to "
                                                         "the latest stored observation.")


class PredictResponse(BaseModel):
    model_name: str
    model_version: str
    model_family: str | None
    horizon_h: int
    origin_ts: datetime
    target_ts: datetime
    predicted_volume: float
    pi_low: float | None
    pi_high: float | None
    interval_coverage_target: float | None
    interval_coverage_test: float | None
    predicted_level: str | None
    generated_at: datetime
    notes: list[str]


class ForecastModel(BaseModel):
    name: str
    version: str
    horizon_h: int | None
    family: str | None
    status: str
    trained_at: datetime | None
    test_metrics: dict | None
    validation_metrics: dict | None
    interval_coverage_test: float | None
    servable: bool = Field(..., description="True when the online prediction endpoint can use it")
