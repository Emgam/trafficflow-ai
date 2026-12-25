"""Queries on traffic_observations. All aggregations are portable SQL (PostgreSQL / SQLite)."""
from datetime import date, datetime, timedelta

from sqlalchemy import Integer, and_, case, cast, func, select
from sqlalchemy.orm import Session

from app.database.models import TrafficObservation as T

TRAIN_END = datetime(2017, 10, 1)  # same split as the pipeline (trafficflow.config.TRAIN_END)


def _range(stmt, start: date | None, end: date | None):
    if start:
        stmt = stmt.where(T.ts >= datetime.combine(start, datetime.min.time()))
    if end:
        stmt = stmt.where(T.ts < datetime.combine(end, datetime.min.time()) + timedelta(days=1))
    return stmt


def latest(db: Session, sources: list[str] | None = None) -> T | None:
    stmt = select(T)
    if sources:
        stmt = stmt.where(T.source.in_(sources))
    return db.scalars(stmt.order_by(T.ts.desc()).limit(1)).first()


def bounds(db: Session) -> tuple[datetime | None, datetime | None]:
    return db.execute(select(func.min(T.ts), func.max(T.ts))).one()


def history(db: Session, start: date | None, end: date | None, limit: int, offset: int,
            source: str | None = None, newest_first: bool = False) -> tuple[list[T], int]:
    stmt = _range(select(T), start, end)
    if source:
        stmt = stmt.where(T.source == source)
    total = db.scalar(select(func.count()).select_from(stmt.subquery()))
    order = T.ts.desc() if newest_first else T.ts.asc()
    rows = db.scalars(stmt.order_by(order).limit(limit).offset(offset)).all()
    return list(rows), int(total or 0)


def window_before(db: Session, ts: datetime, hours: int) -> list[T]:
    """Observations in (ts - hours, ts], oldest first (for lag features / recent context)."""
    stmt = select(T).where(and_(T.ts > ts - timedelta(hours=hours), T.ts <= ts)).order_by(T.ts)
    return list(db.scalars(stmt).all())


def _stat_cols():
    v = cast(T.traffic_volume, Integer)
    return (func.count(v), func.avg(v), func.avg(v * v), func.min(v), func.max(v))


def stat_block(db: Session, start: date | None, end: date | None, *conds) -> dict:
    stmt = _range(select(*_stat_cols()), start, end)
    for c in conds:
        stmt = stmt.where(c)
    n, mean, mean_sq, mn, mx = db.execute(stmt).one()
    std = None
    if n and n > 1 and mean is not None:
        var = max(float(mean_sq) - float(mean) ** 2, 0.0) * n / (n - 1)
        std = round(var ** 0.5, 1)
    out = {"n": int(n or 0), "mean": round(float(mean), 1) if mean is not None else None, "std": std,
           "min": mn, "max": mx}
    out["p50"] = quantile(db, 0.5, start, end, *conds)
    out["p90"] = quantile(db, 0.9, start, end, *conds)
    return out


def quantile(db: Session, q: float, start: date | None, end: date | None, *conds) -> float | None:
    """Nearest-rank quantile with ORDER BY/OFFSET (portable; fine at this table size)."""
    base = _range(select(T.traffic_volume), start, end)
    for c in conds:
        base = base.where(c)
    n = db.scalar(select(func.count()).select_from(base.subquery())) or 0
    if not n:
        return None
    k = min(int(q * n), n - 1)
    return float(db.scalar(base.order_by(T.traffic_volume).offset(k).limit(1)))


def usual_profile(db: Session, dayofweek: int, hour: int, is_holiday: bool) -> tuple[float | None, float | None]:
    """Mean and sample std for this (weekday, hour, holiday) cell on the TRAINING period,
    i.e. the same reference as the pipeline's z-score anomalies."""
    v = cast(T.traffic_volume, Integer)
    n, mean, mean_sq = db.execute(
        select(func.count(v), func.avg(v), func.avg(v * v))
        .where(T.ts < TRAIN_END, T.dayofweek == dayofweek, T.hour == hour, T.is_holiday == is_holiday)).one()
    if not n:
        return None, None
    std = (max(float(mean_sq) - float(mean) ** 2, 0.0) * n / (n - 1)) ** 0.5 if n > 1 else None
    return float(mean), std


def counts_by_source(db: Session) -> dict[str, int]:
    return {s: c for s, c in db.execute(select(T.source, func.count()).group_by(T.source)).all()}


def peak_hour(db: Session, start: date | None, end: date | None) -> int | None:
    stmt = _range(select(T.hour, func.avg(T.traffic_volume).label("m")), start, end)
    stmt = stmt.where(T.is_weekend.is_(False), T.is_holiday.is_(False)).group_by(T.hour).order_by(
        func.avg(T.traffic_volume).desc()).limit(1)
    row = db.execute(stmt).first()
    return row[0] if row else None


# ----------------------------------------------------------------- analytics
def _day_type():
    return case((T.is_holiday.is_(True), "holiday"), (T.is_weekend.is_(True), "weekend"), else_="weekday")


def hourly_profile(db: Session, start: date | None, end: date | None) -> list[dict]:
    dt = _day_type().label("day_type")
    stmt = _range(select(T.hour, dt, func.avg(T.traffic_volume), func.count()), start, end).group_by(T.hour, dt)
    return [{"hour": h, "day_type": d, "avg_volume": round(float(m), 1), "n": n}
            for h, d, m, n in db.execute(stmt.order_by(T.hour)).all()]


def dow_hour_heatmap(db: Session, start: date | None, end: date | None) -> list[dict]:
    stmt = _range(select(T.dayofweek, T.hour, func.avg(T.traffic_volume)), start, end).group_by(T.dayofweek, T.hour)
    return [{"dayofweek": d, "hour": h, "avg_volume": round(float(m), 1)}
            for d, h, m in db.execute(stmt.order_by(T.dayofweek, T.hour)).all()]


def daily_series(db: Session, start: date | None, end: date | None, min_hours: int = 20) -> list[dict]:
    n = func.count().label("n")
    stmt = (_range(select(T.date, func.avg(T.traffic_volume), func.sum(T.traffic_volume), n), start, end)
            .group_by(T.date).having(func.count() >= min_hours).order_by(T.date))
    return [{"date": d, "avg_volume": round(float(m), 1), "total_volume": int(s), "hours": c}
            for d, m, s, c in db.execute(stmt).all()]


def monthly_series(db: Session, start: date | None, end: date | None) -> list[dict]:
    stmt = (_range(select(T.year, T.month, func.avg(T.traffic_volume), func.count()), start, end)
            .group_by(T.year, T.month).order_by(T.year, T.month))
    return [{"year": y, "month": m, "avg_volume": round(float(a), 1), "hours": n}
            for y, m, a, n in db.execute(stmt).all()]


def weekday_vs_weekend(db: Session, start: date | None, end: date | None) -> list[dict]:
    dt = _day_type().label("day_type")
    stmt = _range(select(dt, func.avg(T.traffic_volume), func.count()), start, end).group_by(dt)
    return [{"day_type": d, "avg_volume": round(float(m), 1), "hours": n} for d, m, n in db.execute(stmt).all()]


def weather_impact(db: Session, start: date | None, end: date | None, min_n: int = 30) -> list[dict]:
    """Weekdays 06:00-19:59 only, to neutralise the hour-of-day effect (as in the EDA)."""
    stmt = (_range(select(T.weather_main, func.avg(T.traffic_volume), func.count()), start, end)
            .where(T.is_weekend.is_(False), T.is_holiday.is_(False), T.hour.between(6, 19))
            .group_by(T.weather_main).having(func.count() >= min_n).order_by(func.avg(T.traffic_volume)))
    return [{"weather_main": w, "avg_volume": round(float(m), 1), "hours": n} for w, m, n in db.execute(stmt).all()]


def temperature_impact(db: Session, start: date | None, end: date | None, bin_c: int = 5) -> list[dict]:
    # +40 °C offset keeps values positive, so the integer cast equals floor() (portable)
    b = cast((T.temp_c + 40) / bin_c, Integer).label("b")
    stmt = (_range(select(b, func.avg(T.traffic_volume), func.count()), start, end)
            .where(T.temp_c.is_not(None), T.is_weekend.is_(False), T.hour.between(6, 19))
            .group_by(b).order_by(b))
    return [{"temp_from_c": int(k) * bin_c - 40, "temp_to_c": int(k) * bin_c - 40 + bin_c,
             "avg_volume": round(float(m), 1), "hours": n} for k, m, n in db.execute(stmt).all()]


def precipitation_impact(db: Session, start: date | None, end: date | None) -> list[dict]:
    kind = case((T.snow_1h > 0, "snow"), (T.rain_1h > 0, "rain"), else_="dry").label("kind")
    stmt = (_range(select(kind, func.avg(T.traffic_volume), func.count()), start, end)
            .where(T.is_weekend.is_(False), T.is_holiday.is_(False), T.hour.between(6, 19)).group_by(kind))
    return [{"precipitation": k, "avg_volume": round(float(m), 1), "hours": n} for k, m, n in db.execute(stmt).all()]


def holiday_impact(db: Session, start: date | None, end: date | None) -> list[dict]:
    """Weekdays only: public holidays vs normal working days, per hour."""
    stmt = (_range(select(T.is_holiday, T.hour, func.avg(T.traffic_volume), func.count()), start, end)
            .where(T.is_weekend.is_(False)).group_by(T.is_holiday, T.hour).order_by(T.hour))
    return [{"is_holiday": bool(h), "hour": hr, "avg_volume": round(float(m), 1), "hours": n}
            for h, hr, m, n in db.execute(stmt).all()]


def volume_distribution(db: Session, start: date | None, end: date | None, bin_width: int = 250) -> list[dict]:
    b = cast(T.traffic_volume / bin_width, Integer).label("b")
    stmt = _range(select(b, func.count()), start, end).group_by(b).order_by(b)
    return [{"from": int(k) * bin_width, "to": int(k) * bin_width + bin_width, "hours": n}
            for k, n in db.execute(stmt).all()]
