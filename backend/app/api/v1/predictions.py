from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.api.deps import Page, Range, date_range, pagination
from app.database.session import get_db
from app.repositories import results as repo
from app.schemas.common import Envelope, Meta
from app.schemas.predictions import ForecastModel, PredictionOut, PredictRequest, PredictResponse
from app.services import predictions as svc
from app.services.model_server import ModelServer, get_model_server

router = APIRouter(prefix="/predictions", tags=["predictions"])


@router.get("", response_model=Envelope[list[PredictionOut]])
def list_predictions(rng: Range = Depends(date_range), page: Page = Depends(pagination),
                     model_name: str | None = Query(None, max_length=64, pattern=r"^[a-zA-Z0-9_]+$"),
                     horizon_h: int | None = Query(None, ge=1, le=24),
                     source: str | None = Query(None, pattern="^(test_backtest|online|stream_replay|kafka)$"),
                     db: Session = Depends(get_db)):
    """Stored predictions. `test_backtest` = forecasts on the held-out test year (with actuals)."""
    rows, total = repo.predictions(db, model_name, horizon_h, rng.start, rng.end, source, page.limit, page.offset)
    return Envelope(data=[PredictionOut.model_validate(r) for r in rows],
                    meta=Meta(total=total, limit=page.limit, offset=page.offset, source=source))


@router.post("/predict", response_model=Envelope[PredictResponse])
def predict(req: PredictRequest, db: Session = Depends(get_db),
            server: ModelServer = Depends(get_model_server)):
    """Forecast the volume `horizon_h` hours after `origin_ts` with the production model of that horizon.
    Only horizons with a promoted model are accepted (see GET /predictions/models)."""
    data = svc.predict(db, server, req)
    return Envelope(data=data, meta=Meta(source="online", data_as_of=data.origin_ts))


@router.get("/models", response_model=Envelope[list[ForecastModel]])
def models(db: Session = Depends(get_db), server: ModelServer = Depends(get_model_server)):
    return Envelope(data=svc.model_catalogue(db, server))
