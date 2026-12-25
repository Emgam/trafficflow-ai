"""FastAPI application: routers, error handling, CORS, health/readiness."""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy import text
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import __version__
from app.api.v1 import live, predictions, results, traffic
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.database.session import get_engine
from app.middleware.request_context import RequestContextMiddleware
from app.services.errors import ServiceError
from app.services.model_server import get_model_server

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = get_settings()
    configure_logging(s.log_level, s.log_json)
    get_engine()  # create the pool once
    server = get_model_server()
    log.info("api started", extra={"event": "startup"})
    log.info("model serving: %s, production horizons on disk: %s", server.state,
             sorted(server.production_cards()))
    yield
    engine = get_engine()
    if engine.dialect.name != "sqlite":   # disposing would destroy an in-memory SQLite test database
        engine.dispose()


def _error(status: int, code: str, message: str, details=None) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message, "details": details}})


def create_app() -> FastAPI:
    s = get_settings()
    app = FastAPI(title=s.app_name, version=__version__, lifespan=lifespan,
                  description="Traffic analytics API over the UCI Metro Interstate Traffic Volume dataset "
                              "(historical data, Oct 2012 - Sep 2018). Responses use the envelope "
                              "{data, meta}; errors use {error: {code, message, details}}.")
    app.add_middleware(CORSMiddleware, allow_origins=s.cors_origins, allow_credentials=False,
                       allow_methods=["GET", "POST"], allow_headers=["*"])
    app.add_middleware(RequestContextMiddleware)

    @app.exception_handler(ServiceError)
    async def service_error(_: Request, e: ServiceError):
        return _error(e.status_code, e.code, e.message, e.details)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, e: RequestValidationError):
        details = [{"loc": list(err["loc"]), "msg": err["msg"], "type": err["type"]} for err in e.errors()]
        return _error(422, "validation_error", "invalid request parameters", details)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_: Request, e: StarletteHTTPException):
        return _error(e.status_code, "http_error", str(e.detail))

    @app.exception_handler(Exception)
    async def unhandled(_: Request, e: Exception):
        log.exception("unhandled error")
        return _error(500, "internal_error", "internal server error")

    @app.get("/health", tags=["health"])
    def health():
        """Liveness: the process answers."""
        return {"status": "ok", "version": __version__}

    @app.get("/ready", tags=["health"])
    def ready():
        """Readiness: the database answers and holds observations."""
        try:
            with get_engine().connect() as c:
                c.execute(text("SELECT 1"))
                n = c.execute(text("SELECT COUNT(*) FROM traffic_observations")).scalar()
        except Exception as e:  # noqa: BLE001 - readiness reports, it does not raise
            return _error(503, "not_ready", "database unavailable", {"reason": type(e).__name__})
        if not n:
            return _error(503, "not_ready", "no observation loaded (run python -m app.etl.load_outputs)")
        return {"status": "ready", "observations": n}

    prefix = "/api/v1"
    app.include_router(traffic.router, prefix=prefix)
    app.include_router(predictions.router, prefix=prefix)
    for r in (results.congestion, results.anomalies, results.analytics, results.monitoring):
        app.include_router(r, prefix=prefix)
    app.include_router(live.router, prefix=prefix)
    return app


app = create_app()
