"""Queries on predictions, congestion classifications, anomalies, models and system events."""
from datetime import date, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.database.models import (
    Anomaly,
    CongestionClassification,
    ModelEvaluation,
    ModelMetadata,
    Prediction,
    SystemEvent,
)
from app.database.models import TrafficObservation as T


def _between(stmt, col, start: date | None, end: date | None):
    if start:
        stmt = stmt.where(col >= datetime.combine(start, datetime.min.time()))
    if end:
        stmt = stmt.where(col < datetime.combine(end, datetime.min.time()) + timedelta(days=1))
    return stmt


def _page(db: Session, stmt, order, limit: int, offset: int):
    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    return list(db.scalars(stmt.order_by(order).limit(limit).offset(offset)).all()), int(total)


# ----------------------------------------------------------------- predictions
def predictions(db: Session, model_name: str | None, horizon_h: int | None, start: date | None,
                end: date | None, source: str | None, limit: int, offset: int):
    stmt = _between(select(Prediction), Prediction.target_ts, start, end)
    if model_name:
        stmt = stmt.where(Prediction.model_name == model_name)
    if horizon_h:
        stmt = stmt.where(Prediction.horizon_h == horizon_h)
    if source:
        stmt = stmt.where(Prediction.source == source)
    return _page(db, stmt, Prediction.target_ts.asc(), limit, offset)


def add_prediction(db: Session, p: Prediction) -> Prediction:
    db.add(p)
    db.commit()
    return p


def prediction_error_summary(db: Session, model_name: str, horizon_h: int | None = None) -> dict:
    err = Prediction.predicted_volume - Prediction.actual_volume
    stmt = select(func.count(), func.avg(func.abs(err)), func.avg(err * err), func.avg(err)).where(
        Prediction.model_name == model_name, Prediction.actual_volume.is_not(None))
    if horizon_h:
        stmt = stmt.where(Prediction.horizon_h == horizon_h)
    n, mae, mse, bias = db.execute(stmt).one()
    return {"n": int(n or 0), "mae": round(float(mae), 1) if mae is not None else None,
            "rmse": round(float(mse) ** 0.5, 1) if mse is not None else None,
            "bias": round(float(bias), 1) if bias is not None else None}


# ----------------------------------------------------------------- congestion
def latest_congestion(db: Session) -> CongestionClassification | None:
    return db.scalars(select(CongestionClassification).order_by(CongestionClassification.ts.desc()).limit(1)).first()


def congestion_history(db: Session, start: date | None, end: date | None, limit: int, offset: int):
    stmt = _between(select(CongestionClassification), CongestionClassification.ts, start, end)
    return _page(db, stmt, CongestionClassification.ts.asc(), limit, offset)


def congestion_distribution(db: Session, start: date | None, end: date | None) -> dict:
    C = CongestionClassification
    obs = db.execute(_between(select(C.observed_level, func.count()), C.ts, start, end)
                     .group_by(C.observed_level)).all()
    conf = db.execute(_between(select(C.observed_level, C.predicted_level, func.count()), C.ts, start, end)
                      .where(C.predicted_level.is_not(None)).group_by(C.observed_level, C.predicted_level)).all()
    by_hour = db.execute(_between(select(T.hour, C.observed_level, func.count())
                                  .join(T, T.ts == C.ts), C.ts, start, end)
                         .group_by(T.hour, C.observed_level).order_by(T.hour, C.observed_level)).all()
    return {"observed": {int(k): n for k, n in obs},
            "confusion": [{"observed": int(o), "predicted": int(p), "n": n} for o, p, n in conf],
            "by_hour": [{"hour": int(h), "level": int(level), "n": n} for h, level, n in by_hour]}


# ----------------------------------------------------------------- anomalies
def anomalies(db: Session, anomaly_type: str | None, min_abs_z: float | None, start: date | None,
              end: date | None, limit: int, offset: int, newest_first: bool = True):
    stmt = _between(select(Anomaly), Anomaly.ts, start, end)
    if anomaly_type:
        stmt = stmt.where(Anomaly.anomaly_type == anomaly_type)
    if min_abs_z:
        stmt = stmt.where(func.abs(Anomaly.z_score) >= min_abs_z)
    return _page(db, stmt, Anomaly.ts.desc() if newest_first else Anomaly.ts.asc(), limit, offset)


def anomaly_statistics(db: Session, start: date | None, end: date | None) -> dict:
    A = Anomaly
    by_type = db.execute(_between(select(A.anomaly_type, func.count(), func.avg(func.abs(A.z_score)),
                                         func.max(func.abs(A.z_score))), A.ts, start, end)
                         .group_by(A.anomaly_type)).all()
    by_weather = db.execute(_between(select(A.anomaly_type, A.weather_main, func.count()), A.ts, start, end)
                            .group_by(A.anomaly_type, A.weather_main).order_by(func.count().desc())).all()
    on_holiday = db.execute(_between(select(A.anomaly_type, func.count()), A.ts, start, end)
                            .where(A.holiday_name.is_not(None)).group_by(A.anomaly_type)).all()
    first_last = db.execute(_between(select(func.min(A.ts), func.max(A.ts), func.count()), A.ts, start, end)).one()
    return {
        "total": int(first_last[2] or 0), "first": first_last[0], "last": first_last[1],
        "by_type": [{"type": t, "n": n, "mean_abs_z": round(float(m), 2), "max_abs_z": round(float(x), 2)}
                    for t, n, m, x in by_type],
        "by_weather": [{"type": t, "weather_main": w, "n": n} for t, w, n in by_weather],
        "on_holidays": {t: n for t, n in on_holiday},
    }


# ----------------------------------------------------------------- models
def models(db: Session) -> list[ModelMetadata]:
    return list(db.scalars(select(ModelMetadata).order_by(ModelMetadata.name, ModelMetadata.trained_at.desc())))


def production_models(db: Session) -> list[ModelMetadata]:
    return [m for m in models(db) if m.status.startswith("production")]


def evaluations(db: Session, model_name: str | None = None) -> list[ModelEvaluation]:
    stmt = select(ModelEvaluation)
    if model_name:
        stmt = stmt.where(ModelEvaluation.model_name == model_name)
    return list(db.scalars(stmt))


# ----------------------------------------------------------------- events
def add_event(db: Session, component: str, event: str, level: str = "INFO", details: dict | None = None) -> None:
    db.add(SystemEvent(component=component, event=event, level=level, details=details))
    db.commit()


def last_events(db: Session, limit: int = 20, component: str | None = None) -> list[SystemEvent]:
    stmt = select(SystemEvent)
    if component:
        stmt = stmt.where(SystemEvent.component == component)
    return list(db.scalars(stmt.order_by(SystemEvent.event_ts.desc()).limit(limit)))


def last_event(db: Session, component: str, event: str | None = None) -> SystemEvent | None:
    stmt = select(SystemEvent).where(SystemEvent.component == component)
    if event:
        stmt = stmt.where(SystemEvent.event == event)
    return db.scalars(stmt.order_by(SystemEvent.event_ts.desc()).limit(1)).first()
