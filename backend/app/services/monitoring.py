"""Model registry view, drift status and system health."""
import os
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.repositories import results as rrepo
from app.repositories import traffic as trepo
from app.schemas.monitoring import ComponentStatus, ModelInfo, SystemStatus
from app.services import artifacts
from app.services.model_server import ModelServer


def models(db: Session) -> list[ModelInfo]:
    out = []
    for m in rrepo.models(db):
        card = m.card or {}
        metrics = {k: v for k, v in (card.get("metrics") or {}).items() if k in ("validation", "test", "seuils")}
        iv = (card.get("metrics") or {}).get("intervalles")
        if iv:
            metrics["intervals"] = {k: iv.get(k) for k in ("couverture_cible", "couverture_observee",
                                                           "largeur_moyenne")}
        out.append(ModelInfo(name=m.name, version=m.version, task=m.task, status=m.status, family=m.family,
                             horizon_h=m.horizon_h, trained_at=m.trained_at, git_revision=m.git_revision,
                             dataset_sha256=m.dataset_sha256, metrics=metrics, promotion=card.get("promotion"),
                             notes=card.get("notes") or []))
    return out


def drift(db: Session) -> dict:
    """Drift reports are produced by the Phase 7 Evidently job (outputs/metrics/drift_report.json).
    Until then the endpoint says so explicitly instead of returning invented numbers."""
    report = artifacts.metrics("drift_report.json")
    if report is None:
        return {"status": "not_computed",
                "detail": "aucun rapport de dérive : le calcul (Evidently) arrive en phase 7",
                "report": None}
    return {"status": "ok", "detail": None, "report": report}


def system(db: Session, server: ModelServer) -> SystemStatus:
    comps: list[ComponentStatus] = [ComponentStatus(name="api", status="ok")]
    try:
        db.execute(text("SELECT 1"))
        comps.append(ComponentStatus(name="database", status="ok", detail=db.bind.dialect.name))
        db_ok = True
    except Exception as e:  # noqa: BLE001 - reported as a component status
        comps.append(ComponentStatus(name="database", status="down", detail=type(e).__name__))
        db_ok = False

    if db_ok:
        last = trepo.latest(db)
        loader = rrepo.last_event(db, "loader", "load_completed")
        comps.append(ComponentStatus(
            name="data", status="ok" if last else "degraded",
            detail=(f"dernière observation {last.ts} (source {last.source})" if last
                    else "aucune donnée chargée"),
            last_seen=loader.event_ts if loader else None))
        live = trepo.latest(db, ["stream_replay", "kafka"])
        stream_evt = rrepo.last_event(db, "streaming")
        comps.append(ComponentStatus(
            name="streaming", status="ok" if live else "not_configured",
            detail=(f"dernier événement {live.ts} via {live.source}" if live
                    else "aucun flux n'a écrit en base (Kafka / rejeu : phase 6)"),
            last_seen=stream_evt.event_ts if stream_evt else None))
        # an error is open while it is the latest event of its component (no later successful run)
        latest_by_component: dict = {}
        for e in rrepo.last_events(db, 50):          # newest first
            latest_by_component.setdefault(e.component, e)
        errors = [e for e in latest_by_component.values() if e.level == "ERROR"]
        events = [{"ts": e.event_ts, "component": e.component, "level": e.level, "event": e.event,
                   "details": e.details} for e in rrepo.last_events(db, 10)]
    else:
        errors, events = [], []

    st = server.status()
    comps.append(ComponentStatus(
        name="model_serving",
        status={"ready": "ok", "not_started": "ok", "disabled": "not_configured"}.get(st["state"], "degraded"),
        detail=f"état {st['state']} ; horizons disponibles {st['available_horizons']}"
               + (f" ; erreur : {st['error']}" if st["error"] else "")))
    models_dir = server.models_dir
    # names only: the absolute path of the host would leak through a public endpoint
    prod = sorted(d for d in (os.listdir(models_dir) if os.path.isdir(models_dir) else [])
                  if os.path.isfile(os.path.join(models_dir, d, "model_card.json")))
    comps.append(ComponentStatus(name="model_artifacts", status="ok" if prod else "down",
                                 detail=f"{len(prod)} modèle(s) avec fiche : {', '.join(prod)}" if prod
                                 else "aucun modèle avec fiche model_card.json"))
    comps.append(ComponentStatus(name="kafka", status="not_configured", detail="intégration en phase 6"))
    if errors:
        comps.append(ComponentStatus(name="processing_errors", status="degraded",
                                     detail="dernier événement en erreur : " + ", ".join(
                                         f"{e.component} ({e.event})" for e in errors),
                                     last_seen=errors[0].event_ts))
    worst = "down" if any(c.status == "down" for c in comps) else (
        "degraded" if any(c.status == "degraded" for c in comps) else "ok")
    return SystemStatus(status=worst, components=comps, last_events=events)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
