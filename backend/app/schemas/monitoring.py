from datetime import datetime

from pydantic import BaseModel

from app.schemas.common import ORMModel


class CongestionOut(ORMModel):
    ts: datetime
    traffic_volume: int
    observed_level: int
    predicted_level: int | None
    model_version: str
    source: str


class AnomalyOut(ORMModel):
    ts: datetime
    traffic_volume: int
    expected_volume: float
    expected_std: float
    z_score: float
    anomaly_type: str
    method: str
    threshold: float
    weather_main: str | None
    holiday_name: str | None
    source: str


class ModelInfo(BaseModel):
    name: str
    version: str
    task: str | None
    status: str
    family: str | None
    horizon_h: int | None
    trained_at: datetime | None
    git_revision: str | None
    dataset_sha256: str | None
    metrics: dict
    promotion: dict | None
    notes: list[str]


class ComponentStatus(BaseModel):
    name: str
    status: str            # ok | degraded | down | not_configured
    detail: str | None = None
    last_seen: datetime | None = None


class SystemStatus(BaseModel):
    status: str
    components: list[ComponentStatus]
    last_events: list[dict]
