from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.api.deps import Page, Range, date_range, pagination
from app.database.session import get_db
from app.repositories import traffic as repo
from app.schemas.common import DATA_NOTICE, Envelope, Meta
from app.schemas.traffic import CurrentTraffic, Observation, TrafficStatistics
from app.services import traffic as svc

router = APIRouter(prefix="/traffic", tags=["traffic"])


@router.get("/current", response_model=Envelope[CurrentTraffic])
def current(db: Session = Depends(get_db)):
    """Latest observation (streamed data first, else the last historical hour), its relative
    intensity level and its deviation from the usual volume for that weekday/hour."""
    data = svc.current(db)
    return Envelope(data=data, meta=Meta(source=data.observation.source, data_as_of=data.observation.ts,
                                         notice=DATA_NOTICE))


@router.get("/history", response_model=Envelope[list[Observation]])
def history(rng: Range = Depends(date_range), page: Page = Depends(pagination),
            source: str | None = Query(None, pattern="^(historical|stream_replay|kafka)$"),
            order: str = Query("asc", pattern="^(asc|desc)$"), db: Session = Depends(get_db)):
    rows, total = repo.history(db, rng.start, rng.end, page.limit, page.offset, source, order == "desc")
    return Envelope(data=[Observation.model_validate(r) for r in rows],
                    meta=Meta(total=total, limit=page.limit, offset=page.offset, notice=DATA_NOTICE,
                              data_as_of=rows[-1].ts if rows and order == "asc" else (rows[0].ts if rows else None)))


@router.get("/statistics", response_model=Envelope[TrafficStatistics])
def statistics(rng: Range = Depends(date_range), db: Session = Depends(get_db)):
    data = svc.statistics(db, rng.start, rng.end)
    return Envelope(data=data, meta=Meta(data_as_of=data.end, notice=DATA_NOTICE))
