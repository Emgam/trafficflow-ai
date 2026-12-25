from datetime import date, datetime

from pydantic import BaseModel, Field

from app.schemas.common import ORMModel


class Observation(ORMModel):
    ts: datetime
    traffic_volume: int
    temp_c: float | None = None
    rain_1h: float | None = None
    snow_1h: float | None = None
    clouds_all: int | None = None
    weather_main: str | None = None
    weather_description: str | None = None
    is_holiday: bool
    holiday_name: str | None = None
    source: str


class IntensityLevel(BaseModel):
    level: int = Field(..., ge=0, le=3)
    name: str
    thresholds: list[float]
    definition: str = ("Niveau d'intensité relative : quantiles P50/P75/P90 du volume horaire de la période "
                       "d'entraînement. Ce n'est pas une mesure de congestion routière vérifiée.")


class CurrentTraffic(BaseModel):
    observation: Observation
    level: IntensityLevel | None
    usual_volume: float | None = Field(None, description="Mean volume for this weekday/hour/holiday in history")
    z_score: float | None = None
    previous_24h_avg: float | None = None


class StatBlock(BaseModel):
    n: int
    mean: float | None
    std: float | None
    min: int | None
    max: int | None
    p50: float | None = None
    p90: float | None = None


class TrafficStatistics(BaseModel):
    start: datetime | None
    end: datetime | None
    overall: StatBlock
    weekday: StatBlock
    weekend: StatBlock
    holiday: StatBlock
    peak_hour_weekday: int | None
    sources: dict[str, int]


class DateRange(BaseModel):
    start: date | None = None
    end: date | None = None
