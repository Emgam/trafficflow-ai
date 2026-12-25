"""Congestion, anomalies, analytics and monitoring endpoints."""
from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.api.deps import Page, Range, date_range, pagination
from app.database.session import get_db
from app.repositories import results as repo
from app.schemas.common import DATA_NOTICE, Envelope, Meta
from app.schemas.monitoring import AnomalyOut, CongestionOut, ModelInfo, SystemStatus
from app.services import artifacts
from app.services import monitoring as mon
from app.services import traffic as tsvc
from app.services.errors import NotFound
from app.services.model_server import ModelServer, get_model_server

LEVEL_NOTE = ("Niveaux = quantiles P50/P75/P90 du volume horaire (période d'entraînement) : intensité relative "
              "du trafic, pas une congestion routière vérifiée.")

congestion = APIRouter(prefix="/congestion", tags=["congestion"])
anomalies = APIRouter(prefix="/anomalies", tags=["anomalies"])
analytics = APIRouter(prefix="/analytics", tags=["analytics"])
monitoring = APIRouter(prefix="/monitoring", tags=["monitoring"])


# ----------------------------------------------------------------- congestion
@congestion.get("/current")
def congestion_current(db: Session = Depends(get_db)):
    """Relative intensity level of the latest observation, plus the latest classifier output."""
    cur = tsvc.current(db)
    clf = repo.latest_congestion(db)
    cfg = artifacts.congestion_config() or {}
    return Envelope(data={"observation_ts": cur.observation.ts, "traffic_volume": cur.observation.traffic_volume,
                          "level": cur.level, "level_names": cfg.get("level_names"),
                          "latest_classification": CongestionOut.model_validate(clf) if clf else None},
                    meta=Meta(source=cur.observation.source, data_as_of=cur.observation.ts, notice=LEVEL_NOTE))


@congestion.get("/history")
def congestion_history(rng: Range = Depends(date_range), page: Page = Depends(pagination),
                       db: Session = Depends(get_db)):
    rows, total = repo.congestion_history(db, rng.start, rng.end, page.limit, page.offset)
    clf_metrics = (artifacts.metrics("congestion_metrics.json") or {}).get("classifieur_rf", {})
    return Envelope(data={"items": [CongestionOut.model_validate(r) for r in rows],
                          "distribution": repo.congestion_distribution(db, rng.start, rng.end),
                          "classifier_test_metrics": {k: clf_metrics.get(k) for k in
                                                      ("accuracy", "f1", "f1_macro", "f1_par_niveau",
                                                       "recall_par_niveau", "precision_par_niveau",
                                                       "matrice_confusion")},
                          "thresholds": (artifacts.congestion_config() or {}).get("thresholds")},
                    meta=Meta(total=total, limit=page.limit, offset=page.offset, source="test_backtest",
                              notice=LEVEL_NOTE))


# ----------------------------------------------------------------- anomalies
@anomalies.get("", response_model=Envelope[list[AnomalyOut]])
def list_anomalies(rng: Range = Depends(date_range), page: Page = Depends(pagination),
                   anomaly_type: str | None = Query(None, alias="type", pattern="^(drop|spike)$"),
                   min_abs_z: float | None = Query(None, ge=0, le=50), db: Session = Depends(get_db)):
    rows, total = repo.anomalies(db, anomaly_type, min_abs_z, rng.start, rng.end, page.limit, page.offset)
    return Envelope(data=[AnomalyOut.model_validate(r) for r in rows],
                    meta=Meta(total=total, limit=page.limit, offset=page.offset,
                              notice="z-score vs profil habituel (jour, heure, férié) de la période d'entraînement"))


@anomalies.get("/statistics")
def anomaly_statistics(rng: Range = Depends(date_range), db: Session = Depends(get_db)):
    cfg = artifacts.congestion_config() or {}
    return Envelope(data={**repo.anomaly_statistics(db, rng.start, rng.end), "z_threshold": cfg.get("z_threshold"),
                          "limitations": ["aucun incident étiqueté : précision/rappel inconnus",
                                          "profil moyen sur 5 ans, sans tendance ni saisonnalité annuelle",
                                          "une chute peut venir d'un incident, d'une fermeture ou d'une panne "
                                          "de capteur"]})


# ----------------------------------------------------------------- analytics
@analytics.get("/hourly")
def hourly(rng: Range = Depends(date_range), db: Session = Depends(get_db)):
    return Envelope(data=tsvc.hourly(db, rng.start, rng.end), meta=Meta(notice=DATA_NOTICE))


@analytics.get("/weather")
def weather(rng: Range = Depends(date_range), db: Session = Depends(get_db)):
    return Envelope(data=tsvc.weather(db, rng.start, rng.end), meta=Meta(notice=DATA_NOTICE))


@analytics.get("/traffic-patterns")
def traffic_patterns(rng: Range = Depends(date_range), db: Session = Depends(get_db)):
    return Envelope(data=tsvc.patterns(db, rng.start, rng.end), meta=Meta(notice=DATA_NOTICE))


# ----------------------------------------------------------------- monitoring
@monitoring.get("/models", response_model=Envelope[list[ModelInfo]])
def monitoring_models(db: Session = Depends(get_db)):
    items = mon.models(db)
    if not items:
        raise NotFound("no model metadata loaded: run the loader")
    return Envelope(data=items)


@monitoring.get("/drift")
def monitoring_drift(db: Session = Depends(get_db)):
    return Envelope(data=mon.drift(db))


@monitoring.get("/system", response_model=Envelope[SystemStatus])
def monitoring_system(db: Session = Depends(get_db), server: ModelServer = Depends(get_model_server)):
    return Envelope(data=mon.system(db, server))
