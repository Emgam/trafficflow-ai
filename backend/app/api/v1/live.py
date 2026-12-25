"""WS /api/v1/live: pushes observations written by the streaming job.

Only rows whose source is `stream_replay` (historical files replayed through
Spark Structured Streaming) or `kafka` are pushed, and every message carries that
source, so a replay is never presented as external live sensor data. When no
streaming job writes to the database, the socket sends `no_live_source` status
messages instead of inventing data.

Messages (JSON):
  {"type": "status", "live": bool, "mode": "stream_replay"|"kafka"|null, "server_time": ..., ...}
  {"type": "observation", "data": {...}, "ingest_latency_s": float}
"""
import asyncio
import logging
from datetime import datetime, timezone

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import select

from app.database.models import TrafficObservation as T
from app.database.session import session_factory
from app.schemas.traffic import Observation
from app.services import artifacts

router = APIRouter(tags=["live"])
log = logging.getLogger(__name__)

POLL_S = 2.0
LIVE_SOURCES = ("stream_replay", "kafka")
BACKLOG = 24


def _fetch_new(after_ingest: datetime | None, limit: int = 500) -> list[T]:
    with session_factory()() as db:
        stmt = select(T).where(T.source.in_(LIVE_SOURCES))
        if after_ingest is None:
            rows = list(db.scalars(stmt.order_by(T.ingested_at.desc(), T.ts.desc()).limit(BACKLOG)))
            return rows[::-1]
        return list(db.scalars(stmt.where(T.ingested_at > after_ingest)
                               .order_by(T.ingested_at, T.ts).limit(limit)))


def _message(o: T) -> dict:
    cfg = artifacts.congestion_config()
    level = artifacts.level_of(o.traffic_volume, cfg["thresholds"]) if cfg else None
    ingested = o.ingested_at if o.ingested_at.tzinfo else o.ingested_at.replace(tzinfo=timezone.utc)
    return {"type": "observation", "source": o.source,
            "data": {**Observation.model_validate(o).model_dump(mode="json"), "level": level},
            "ingested_at": ingested.isoformat(),
            "ingest_age_s": round((datetime.now(timezone.utc) - ingested).total_seconds(), 2)}


@router.websocket("/live")
async def live(ws: WebSocket):
    await ws.accept()
    last_ingest: datetime | None = None
    sent = 0
    try:
        while True:
            rows = await asyncio.to_thread(_fetch_new, last_ingest)
            for o in rows:
                await ws.send_json(_message(o))
                sent += 1
                last_ingest = o.ingested_at
            mode = rows[-1].source if rows else None
            await ws.send_json({"type": "status", "live": bool(rows) or last_ingest is not None,
                                "mode": mode, "events_sent": sent,
                                "server_time": datetime.now(timezone.utc).isoformat(),
                                "detail": None if last_ingest else "no_live_source: aucun job de streaming "
                                                                   "n'a encore écrit d'observation"})
            await asyncio.sleep(POLL_S)
    except WebSocketDisconnect:
        log.info("live client disconnected", extra={"event": "ws_disconnect"})
