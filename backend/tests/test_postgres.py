"""Integration tests on a real PostgreSQL (skipped unless TEST_POSTGRES_URL points to a DISPOSABLE
database: the schema is dropped and recreated through the Alembic migrations)."""
import os

import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = [pytest.mark.postgres,
              pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")]


@pytest.fixture(scope="module")
def pg(app_ctx):
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import text

    from app.database.session import make_engine, session_factory, set_engine
    from tests.conftest import seed

    engine = make_engine(PG_URL)
    with engine.begin() as c:
        c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public"))
    cfg = Config(os.path.join(os.path.dirname(os.path.dirname(__file__)), "alembic.ini"))
    cfg.set_main_option("script_location", os.path.join(os.path.dirname(os.path.dirname(__file__)), "alembic"))
    old = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = PG_URL
    try:
        command.upgrade(cfg, "head")
    finally:
        if old is not None:
            os.environ["DATABASE_URL"] = old
    sqlite_engine = app_ctx[0]
    set_engine(engine)
    with session_factory()() as db:
        seed(db)
    yield engine
    set_engine(sqlite_engine)
    engine.dispose()


@pytest.fixture()
def pg_client(pg, app_ctx):
    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.services.model_server import get_model_server

    app = create_app()
    app.dependency_overrides[get_model_server] = lambda: app_ctx[1]
    with TestClient(app) as c:
        yield c


def test_every_read_endpoint_works_on_postgres(pg_client):
    for path in ["/ready", "/api/v1/traffic/current", "/api/v1/traffic/history", "/api/v1/traffic/statistics",
                 "/api/v1/analytics/hourly", "/api/v1/analytics/weather", "/api/v1/analytics/traffic-patterns",
                 "/api/v1/predictions", "/api/v1/predictions/models", "/api/v1/congestion/current",
                 "/api/v1/congestion/history", "/api/v1/anomalies", "/api/v1/anomalies/statistics",
                 "/api/v1/monitoring/models", "/api/v1/monitoring/drift", "/api/v1/monitoring/system"]:
        r = pg_client.get(path)
        assert r.status_code == 200, (path, r.text)


def test_postgres_results_match_sqlite(pg_client, client):
    """Portable SQL: the same seeded data gives the same aggregates on both engines."""
    for path in ["/api/v1/traffic/statistics", "/api/v1/analytics/weather", "/api/v1/anomalies/statistics"]:
        assert pg_client.get(path).json()["data"] == client.get(path).json()["data"], path


def test_online_prediction_persists_on_postgres(pg_client):
    r = pg_client.post("/api/v1/predictions/predict", json={"horizon_h": 1, "origin_ts": "2017-10-05T07:00:00"})
    assert r.status_code == 200, r.text
    again = pg_client.post("/api/v1/predictions/predict", json={"horizon_h": 1, "origin_ts": "2017-10-05T07:00:00"})
    assert again.status_code == 200
    rows = pg_client.get("/api/v1/predictions", params={"source": "online", "start": "2017-10-05",
                                                        "end": "2017-10-05"}).json()
    assert rows["meta"]["total"] == 1          # same target re-predicted -> updated, not duplicated


def test_loader_upsert_is_idempotent_and_dedups(pg):
    from sqlalchemy import func, select

    from app.database.models import ModelEvaluation
    from app.etl.load_outputs import upsert

    rows = [{"model_name": "m", "model_version": "v", "split": "test", "metric": "rmse", "value": 1.0}]
    upsert(pg, ModelEvaluation, rows, ["model_name", "model_version", "split", "metric"])
    upsert(pg, ModelEvaluation, [{**rows[0], "value": 2.0}], ["model_name", "model_version", "split", "metric"])
    with pg.connect() as c:
        n, v = c.execute(select(func.count(), func.max(ModelEvaluation.value))
                         .where(ModelEvaluation.model_name == "m")).one()
    assert (n, v) == (1, 2.0)


def test_upsert_chunks_stay_under_the_parameter_limit(pg):
    """Rows that omit defaulted columns (created_at) still bind them: 6000 rows x 11 parameters
    would exceed PostgreSQL's 65535 parameters in a single statement."""
    from datetime import datetime, timedelta

    from sqlalchemy import func, select

    from app.database.models import Prediction
    from app.etl.load_outputs import upsert

    t0 = datetime(2017, 10, 1)
    rows = [{"model_name": "chunk_test", "model_version": "v", "horizon_h": 1, "origin_ts": t0 + timedelta(hours=i),
             "target_ts": t0 + timedelta(hours=i + 1), "predicted_volume": 1.0, "pi_low": 0.0, "pi_high": 2.0,
             "actual_volume": 1, "source": "test_backtest"}
            for i in range(7000)]
    assert upsert(pg, Prediction, rows, ["model_name", "model_version", "horizon_h", "target_ts", "source"]) == 7000
    with pg.connect() as c:
        assert c.scalar(select(func.count()).where(Prediction.model_name == "chunk_test")) == 7000
