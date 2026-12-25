"""Stored predictions, model catalogue and online forecasts."""
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.database.models import Prediction, TrafficObservation
from app.repositories import results as rrepo
from app.repositories import traffic as trepo
from app.schemas.predictions import ForecastModel, PredictRequest, PredictResponse
from app.services import artifacts
from app.services.errors import InvalidRequest, NotFound, ServiceUnavailable
from app.services.model_server import HIST_COLS, HISTORY_HOURS, ModelServer


def model_catalogue(db: Session, server: ModelServer) -> list[ForecastModel]:
    servable = set(server.production_cards()) if server.enabled else set()
    out = []
    for m in rrepo.models(db):
        if not (m.name.startswith("forecast_h") or m.name.startswith("pred_")):
            continue
        metrics = (m.card or {}).get("metrics", {})
        iv = metrics.get("intervalles") or {}
        out.append(ForecastModel(
            name=m.name, version=m.version, horizon_h=m.horizon_h, family=m.family, status=m.status,
            trained_at=m.trained_at, test_metrics=metrics.get("test"), validation_metrics=metrics.get("validation"),
            interval_coverage_test=iv.get("couverture_observee"),
            servable=m.horizon_h in servable and m.name == f"forecast_h{m.horizon_h}"
            and m.status.startswith("production")))
    return out


def predict(db: Session, server: ModelServer, req: PredictRequest) -> PredictResponse:
    cards = server.production_cards()
    if req.horizon_h not in cards:
        raise InvalidRequest(f"horizon {req.horizon_h} h has no production model",
                             {"available_horizons": sorted(cards)})
    if req.origin_ts is None:
        last = trepo.latest(db)
        if last is None:
            raise NotFound("no observation loaded")
        origin = last.ts
    else:
        origin = req.origin_ts.replace(tzinfo=None, minute=0, second=0, microsecond=0)
        if db.get(TrafficObservation, origin) is None:
            raise InvalidRequest("no observation at the forecast origin", {"origin_ts": origin.isoformat()})

    history = trepo.window_before(db, origin, HISTORY_HOURS)
    target = origin + timedelta(hours=req.horizon_h)
    # Holiday flag of the target day: known from the data when the target date is in the
    # database (backtesting); otherwise assumed not to be a holiday (stated in notes).
    known = db.scalars(select(TrafficObservation.is_holiday).where(TrafficObservation.date == target.date())
                       .limit(1)).first()
    notes = ["prévision directe : seules les données disponibles à l'origine sont utilisées",
             "intervalle : conformal 90 % calibré sur la validation (par heure de la journée)"]
    if known is None:
        notes.append("jour férié de la date cible inconnu : supposé non férié")
    try:
        value = server.predict([{c: getattr(o, c) for c in HIST_COLS} for o in history], target,
                               bool(known), req.horizon_h)
    except ValueError as e:
        raise InvalidRequest(str(e)) from e
    except RuntimeError as e:
        raise ServiceUnavailable(f"model serving unavailable: {e}") from e

    card = cards[req.horizon_h]
    hw = artifacts.halfwidth_for_hour(card, target.hour)
    iv = card.get("metrics", {}).get("intervalles", {})
    cfg = artifacts.congestion_config()
    level = cfg["level_names"][artifacts.level_of(value, cfg["thresholds"])] if cfg else None
    actual = db.get(TrafficObservation, target)
    version = card.get("created_at", "unknown")
    pred = Prediction(model_name=f"forecast_h{req.horizon_h}", model_version=version, horizon_h=req.horizon_h,
                      origin_ts=origin, target_ts=target, predicted_volume=value,
                      pi_low=max(value - hw, 0.0) if hw is not None else None,
                      pi_high=value + hw if hw is not None else None,
                      actual_volume=actual.traffic_volume if actual else None, source="online")
    _upsert_online(db, pred)
    return PredictResponse(
        model_name=pred.model_name, model_version=version, model_family=card.get("metrics", {}).get("famille"),
        horizon_h=req.horizon_h, origin_ts=origin, target_ts=target, predicted_volume=round(value, 1),
        pi_low=round(pred.pi_low, 1) if pred.pi_low is not None else None,
        pi_high=round(pred.pi_high, 1) if pred.pi_high is not None else None,
        interval_coverage_target=iv.get("couverture_cible"), interval_coverage_test=iv.get("couverture_observee"),
        predicted_level=level, generated_at=datetime.now(timezone.utc), notes=notes)


def _upsert_online(db: Session, p: Prediction) -> None:
    existing = db.scalars(select(Prediction).where(
        Prediction.model_name == p.model_name, Prediction.model_version == p.model_version,
        Prediction.horizon_h == p.horizon_h, Prediction.target_ts == p.target_ts,
        Prediction.source == "online")).first()
    if existing:
        existing.predicted_volume, existing.pi_low, existing.pi_high = p.predicted_volume, p.pi_low, p.pi_high
        existing.origin_ts, existing.actual_volume = p.origin_ts, p.actual_volume
    else:
        db.add(p)
    db.commit()
