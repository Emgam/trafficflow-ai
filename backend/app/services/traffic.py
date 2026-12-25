"""Traffic observations, statistics and analytics (business logic, no HTTP)."""
from datetime import date

from sqlalchemy.orm import Session

from app.database.models import TrafficObservation as T
from app.repositories import traffic as repo
from app.schemas.traffic import CurrentTraffic, IntensityLevel, Observation, StatBlock, TrafficStatistics
from app.services import artifacts
from app.services.errors import NotFound, ServiceUnavailable

LIVE_SOURCES = ["kafka", "stream_replay"]


def current(db: Session) -> CurrentTraffic:
    """Latest observation. Streaming sources take precedence over the historical load when present."""
    obs = repo.latest(db, LIVE_SOURCES) or repo.latest(db)
    if obs is None:
        raise NotFound("no traffic observation loaded: run the loader (python -m app.etl.load_outputs)")
    cfg = artifacts.congestion_config()
    level = None
    if cfg:
        lv = artifacts.level_of(obs.traffic_volume, cfg["thresholds"])
        level = IntensityLevel(level=lv, name=cfg["level_names"][lv], thresholds=cfg["thresholds"])
    mu, sigma = repo.usual_profile(db, obs.dayofweek, obs.hour, obs.is_holiday)
    z = (obs.traffic_volume - mu) / max(sigma, 1.0) if mu is not None and sigma is not None else None
    recent = repo.window_before(db, obs.ts, 24)
    prev = [o.traffic_volume for o in recent if o.ts < obs.ts]
    return CurrentTraffic(
        observation=Observation.model_validate(obs), level=level,
        usual_volume=round(mu, 1) if mu is not None else None,
        z_score=round(z, 2) if z is not None else None,
        previous_24h_avg=round(sum(prev) / len(prev), 1) if prev else None)


def statistics(db: Session, start: date | None, end: date | None) -> TrafficStatistics:
    lo, hi = repo.bounds(db)
    if lo is None:
        raise NotFound("no traffic observation loaded")
    return TrafficStatistics(
        start=lo, end=hi,
        overall=StatBlock(**repo.stat_block(db, start, end)),
        weekday=StatBlock(**repo.stat_block(db, start, end, T.is_weekend.is_(False), T.is_holiday.is_(False))),
        weekend=StatBlock(**repo.stat_block(db, start, end, T.is_weekend.is_(True))),
        holiday=StatBlock(**repo.stat_block(db, start, end, T.is_holiday.is_(True))),
        peak_hour_weekday=repo.peak_hour(db, start, end),
        sources=repo.counts_by_source(db))


def hourly(db: Session, start: date | None, end: date | None) -> dict:
    return {"hourly_profile": repo.hourly_profile(db, start, end),
            "weekday_vs_weekend": repo.weekday_vs_weekend(db, start, end),
            "holiday_impact": repo.holiday_impact(db, start, end)}


def weather(db: Session, start: date | None, end: date | None) -> dict:
    return {"by_condition": repo.weather_impact(db, start, end),
            "by_temperature": repo.temperature_impact(db, start, end),
            "by_precipitation": repo.precipitation_impact(db, start, end),
            "method": "jours ouvrés, 06:00-19:59, pour neutraliser l'effet de l'heure ; corrélation, pas causalité"}


def patterns(db: Session, start: date | None, end: date | None) -> dict:
    return {"daily": repo.daily_series(db, start, end),
            "monthly": repo.monthly_series(db, start, end),
            "heatmap_dow_hour": repo.dow_hour_heatmap(db, start, end),
            "distribution": repo.volume_distribution(db, start, end),
            "dayofweek_convention": "1 = dimanche ... 7 = samedi"}


def require_thresholds() -> list[float]:
    cfg = artifacts.congestion_config()
    if not cfg:
        raise ServiceUnavailable("congestion_config.json not found: run src/03_congestion.py")
    return cfg["thresholds"]
