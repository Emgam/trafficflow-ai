"""ORM schema (PostgreSQL in production; SQLite only in unit tests).

Time conventions:
  * observation / prediction timestamps (ts, target_ts, origin_ts, window_*) are
    NAIVE values in the dataset's local time (Minneapolis), exactly as in the
    UCI data and the Spark pipeline (docs/PROJECT_AUDIT.md R7);
  * bookkeeping timestamps (ingested_at, created_at, event_ts) are UTC-aware.

`source` tells where a row comes from, so historical data is never presented as live:
  historical     - loaded from the batch pipeline outputs (2012-2018 dataset)
  test_backtest  - predictions/classifications on the held-out test year
  stream_replay  - written by the streaming job replaying historical files
  kafka          - written by the streaming job from the Kafka topic
  online         - produced on demand by the API
"""
from datetime import datetime, timezone

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Float,
    Index,
    Integer,
    SmallInteger,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

SOURCES = ("historical", "test_backtest", "stream_replay", "kafka", "online")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


# BIGINT ids in PostgreSQL, INTEGER in SQLite (needed for autoincrement there)
PK = BigInteger().with_variant(Integer, "sqlite")


class TrafficObservation(Base):
    """One cleaned hourly observation (one row per hour, after dedup)."""
    __tablename__ = "traffic_observations"

    ts: Mapped[datetime] = mapped_column(DateTime(timezone=False), primary_key=True)
    date: Mapped[datetime] = mapped_column(Date, nullable=False)
    traffic_volume: Mapped[int] = mapped_column(Integer, nullable=False)
    temp_c: Mapped[float | None] = mapped_column(Float)
    rain_1h: Mapped[float | None] = mapped_column(Float)
    snow_1h: Mapped[float | None] = mapped_column(Float)
    clouds_all: Mapped[int | None] = mapped_column(SmallInteger)
    weather_main: Mapped[str | None] = mapped_column(String(32))
    weather_description: Mapped[str | None] = mapped_column(String(64))
    is_holiday: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    holiday_name: Mapped[str | None] = mapped_column(String(64))
    # Calendar attributes stored once so analytics are plain GROUP BYs (portable, indexable)
    hour: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    dayofweek: Mapped[int] = mapped_column(SmallInteger, nullable=False)  # 1=Sunday ... 7=Saturday (Spark)
    month: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    year: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    is_weekend: Mapped[bool] = mapped_column(Boolean, nullable=False)
    source: Mapped[str] = mapped_column(String(16), nullable=False, default="historical")
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)

    __table_args__ = (
        Index("ix_obs_date", "date"),
        Index("ix_obs_dow_hour", "dayofweek", "hour"),
        Index("ix_obs_source_ts", "source", "ts"),
    )


class TrafficAggregate(Base):
    """Sliding-window aggregates written by the streaming job (window = [start, end))."""
    __tablename__ = "traffic_aggregates"

    window_start: Mapped[datetime] = mapped_column(DateTime(timezone=False), primary_key=True)
    window_end: Mapped[datetime] = mapped_column(DateTime(timezone=False), primary_key=True)
    source: Mapped[str] = mapped_column(String(16), primary_key=True)
    avg_volume: Mapped[float] = mapped_column(Float, nullable=False)
    max_volume: Mapped[int] = mapped_column(Integer, nullable=False)
    n_observations: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class Prediction(Base):
    __tablename__ = "predictions"

    id: Mapped[int] = mapped_column(PK, primary_key=True, autoincrement=True)
    model_name: Mapped[str] = mapped_column(String(64), nullable=False)
    model_version: Mapped[str] = mapped_column(String(64), nullable=False)
    horizon_h: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    origin_ts: Mapped[datetime] = mapped_column(DateTime(timezone=False), nullable=False)
    target_ts: Mapped[datetime] = mapped_column(DateTime(timezone=False), nullable=False)
    predicted_volume: Mapped[float] = mapped_column(Float, nullable=False)
    pi_low: Mapped[float | None] = mapped_column(Float)
    pi_high: Mapped[float | None] = mapped_column(Float)
    actual_volume: Mapped[int | None] = mapped_column(Integer)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)

    __table_args__ = (
        UniqueConstraint("model_name", "model_version", "horizon_h", "target_ts", "source",
                         name="uq_prediction"),
        Index("ix_pred_target", "target_ts"),
        Index("ix_pred_model_h_target", "model_name", "horizon_h", "target_ts"),
    )


class CongestionClassification(Base):
    """Observed traffic-intensity level (volume quantiles) and the classifier's prediction."""
    __tablename__ = "congestion_classifications"

    id: Mapped[int] = mapped_column(PK, primary_key=True, autoincrement=True)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=False), nullable=False)
    model_version: Mapped[str] = mapped_column(String(64), nullable=False)
    traffic_volume: Mapped[int] = mapped_column(Integer, nullable=False)
    observed_level: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    predicted_level: Mapped[int | None] = mapped_column(SmallInteger)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)

    __table_args__ = (
        UniqueConstraint("ts", "model_version", "source", name="uq_congestion"),
        Index("ix_cong_ts", "ts"),
    )


class Anomaly(Base):
    __tablename__ = "anomalies"

    id: Mapped[int] = mapped_column(PK, primary_key=True, autoincrement=True)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=False), nullable=False)
    traffic_volume: Mapped[int] = mapped_column(Integer, nullable=False)
    expected_volume: Mapped[float] = mapped_column(Float, nullable=False)
    expected_std: Mapped[float] = mapped_column(Float, nullable=False)
    z_score: Mapped[float] = mapped_column(Float, nullable=False)
    anomaly_type: Mapped[str] = mapped_column(String(16), nullable=False)   # drop | spike
    method: Mapped[str] = mapped_column(String(32), nullable=False)         # zscore_profile
    threshold: Mapped[float] = mapped_column(Float, nullable=False)
    weather_main: Mapped[str | None] = mapped_column(String(32))
    holiday_name: Mapped[str | None] = mapped_column(String(64))
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)

    __table_args__ = (
        UniqueConstraint("ts", "method", "source", name="uq_anomaly"),
        Index("ix_anom_ts", "ts"),
        Index("ix_anom_type_ts", "anomaly_type", "ts"),
    )


class ModelMetadata(Base):
    """One row per (model, version), copied from model_card.json."""
    __tablename__ = "model_metadata"

    name: Mapped[str] = mapped_column(String(64), primary_key=True)
    version: Mapped[str] = mapped_column(String(64), primary_key=True)
    task: Mapped[str | None] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(String(64), nullable=False)
    family: Mapped[str | None] = mapped_column(String(64))
    horizon_h: Mapped[int | None] = mapped_column(SmallInteger)
    trained_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    git_revision: Mapped[str | None] = mapped_column(String(64))
    dataset_sha256: Mapped[str | None] = mapped_column(String(64))
    features: Mapped[list | None] = mapped_column(JSON)
    params: Mapped[dict | None] = mapped_column(JSON)
    card: Mapped[dict] = mapped_column(JSON, nullable=False)
    path: Mapped[str] = mapped_column(String(256), nullable=False)
    loaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)


class ModelEvaluation(Base):
    __tablename__ = "model_evaluations"

    id: Mapped[int] = mapped_column(PK, primary_key=True, autoincrement=True)
    model_name: Mapped[str] = mapped_column(String(64), nullable=False)
    model_version: Mapped[str] = mapped_column(String(64), nullable=False)
    split: Mapped[str] = mapped_column(String(16), nullable=False)   # validation | test
    metric: Mapped[str] = mapped_column(String(32), nullable=False)
    value: Mapped[float] = mapped_column(Float, nullable=False)

    __table_args__ = (UniqueConstraint("model_name", "model_version", "split", "metric", name="uq_evaluation"),)


class SystemEvent(Base):
    __tablename__ = "system_events"

    id: Mapped[int] = mapped_column(PK, primary_key=True, autoincrement=True)
    event_ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    component: Mapped[str] = mapped_column(String(32), nullable=False)   # loader | streaming | api | ...
    level: Mapped[str] = mapped_column(String(8), nullable=False)        # INFO | WARNING | ERROR
    event: Mapped[str] = mapped_column(String(64), nullable=False)
    details: Mapped[dict | None] = mapped_column(JSON)

    __table_args__ = (Index("ix_event_component_ts", "component", "event_ts"),)
