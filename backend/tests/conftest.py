"""Backend test fixtures: in-memory SQLite, seeded data, temporary artifacts and a fake model server
(no Spark, no PostgreSQL needed). PostgreSQL-specific behaviour is covered by test_postgres.py,
which runs only when TEST_POSTGRES_URL is set."""
import json
import os
from datetime import date, datetime, timedelta

import pytest

os.environ.setdefault("DATABASE_URL", "sqlite://")
os.environ.setdefault("LOG_JSON", "false")


def _card(name, horizon, status="production", created="2026-12-25T12:00:00+00:00"):
    return {"name": name, "task": "regression", "created_at": created, "status": status,
            "code": {"git": "abc123"}, "dataset": {"sha256": "f" * 64}, "features": ["hour"],
            "params": {"maxDepth": 12}, "notes": ["test"],
            "metrics": {"famille": "RandomForest", "horizon_h": horizon,
                        "validation": {"rmse": 250.0, "mae": 160.0, "r2": 0.98},
                        "test": {"rmse": 240.0, "mae": 150.0, "r2": 0.985},
                        "intervalles": {"couverture_cible": 0.9, "global": 300.0, "par_hour": {"8": 500.0},
                                        "groupe": "hour", "couverture_observee": 0.9, "largeur_moyenne": 600.0}},
            "promotion": {"promote": True, "reasons": ["OK"]}}


@pytest.fixture(scope="session")
def artifacts_dir(tmp_path_factory):
    root = tmp_path_factory.mktemp("project")
    models, metrics = root / "models", root / "outputs" / "metrics"
    for name, h in (("forecast_h1", 1), ("forecast_h6", 6), ("pred_B", 1)):
        (models / name).mkdir(parents=True)
        (models / name / "model_card.json").write_text(json.dumps(_card(name, h)), encoding="utf-8")
    metrics.mkdir(parents=True)
    (metrics / "congestion_config.json").write_text(json.dumps(
        {"thresholds": [3397.0, 4943.0, 5830.0], "level_names": ["Fluide", "Modéré", "Dense", "Congestionné"],
         "z_threshold": 2.5}), encoding="utf-8")
    (metrics / "congestion_metrics.json").write_text(json.dumps(
        {"classifieur_rf": {"accuracy": 0.9, "f1": 0.9, "f1_macro": 0.88}}), encoding="utf-8")
    os.environ["MODELS_DIR"] = str(models)
    os.environ["METRICS_DIR"] = str(metrics)
    os.environ["PROJECT_ROOT"] = str(root)
    return root


def volume(t: datetime) -> int:
    weekday = t.isoweekday() <= 5
    return 800 + 40 * t.hour + (4500 if weekday and t.hour in (7, 8, 16, 17) else 0)


def seed(db):
    from app.database.models import Anomaly, CongestionClassification, ModelMetadata, Prediction, TrafficObservation

    t0 = datetime(2017, 9, 1)  # spans the train/test boundary (2017-10-01)
    for i in range(24 * 45):
        t = t0 + timedelta(hours=i)
        if t == datetime(2017, 9, 20, 3):        # one gap in the series
            continue
        dow = t.isoweekday() % 7 + 1             # Spark convention: 1=Sunday
        hol = t.date() == date(2017, 9, 4)       # Labor Day
        db.add(TrafficObservation(ts=t, date=t.date(), traffic_volume=volume(t), temp_c=15.0, rain_1h=0.0,
                                  snow_1h=0.0, clouds_all=20, weather_main="Rain" if i % 10 == 0 else "Clouds",
                                  weather_description="x", is_holiday=hol,
                                  holiday_name="Labor Day" if hol else None, hour=t.hour, dayofweek=dow,
                                  month=t.month, year=t.year, is_weekend=dow in (1, 7), source="historical"))
    for i in range(48):
        t = datetime(2017, 10, 2) + timedelta(hours=i)
        db.add(Prediction(model_name="forecast_h1", model_version="2026-12-25T12:00:00+00:00", horizon_h=1,
                          origin_ts=t - timedelta(hours=1), target_ts=t, predicted_volume=volume(t) + 100,
                          pi_low=volume(t) - 400, pi_high=volume(t) + 600, actual_volume=volume(t),
                          source="test_backtest"))
        db.add(CongestionClassification(ts=t, model_version="v1", traffic_volume=volume(t),
                                        observed_level=0 if volume(t) < 3397 else 3,
                                        predicted_level=0 if volume(t) < 3397 else 2, source="test_backtest"))
    db.add(Anomaly(ts=datetime(2017, 10, 3, 8), traffic_volume=1200, expected_volume=5600, expected_std=400,
                   z_score=-11.0, anomaly_type="drop", method="zscore_profile", threshold=2.5,
                   weather_main="Snow", holiday_name=None, source="test_backtest"))
    db.add(Anomaly(ts=datetime(2017, 10, 7, 23), traffic_volume=3500, expected_volume=2000, expected_std=500,
                   z_score=3.0, anomaly_type="spike", method="zscore_profile", threshold=2.5,
                   weather_main="Clear", holiday_name=None, source="test_backtest"))
    for name, h in (("forecast_h1", 1), ("forecast_h6", 6), ("pred_B", 1)):
        db.add(ModelMetadata(name=name, version="2026-12-25T12:00:00+00:00", task="regression",
                             status="production", family="RandomForest", horizon_h=h,
                             trained_at=datetime(2026, 12, 25, 12), card=_card(name, h), path=f"models/{name}"))
    db.commit()


class FakeServer:
    """Stands in for the Spark model server: same interface, deterministic output."""
    enabled = True
    state = "ready"
    error = None

    def __init__(self, models_dir):
        from app.services.model_server import ModelServer

        self._real = ModelServer(models_dir)
        self.models_dir = models_dir
        self.calls = []

    def production_cards(self):
        return self._real.production_cards()

    def status(self):
        return {"state": self.state, "error": self.error, "loaded_horizons": [1, 6],
                "available_horizons": sorted(self.production_cards())}

    def predict(self, history, target_ts, target_is_holiday, h):
        self.calls.append((len(history), target_ts, target_is_holiday, h))
        if self.state != "ready":
            raise RuntimeError("java not found")
        return float(sum(r["traffic_volume"] for r in history[-3:]) / 3)


@pytest.fixture(scope="session")
def app_ctx(artifacts_dir):
    from app.core.config import get_settings

    get_settings.cache_clear()
    from app.database.models import Base
    from app.database.session import make_engine, session_factory, set_engine

    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    set_engine(engine)
    with session_factory()() as db:
        seed(db)
    from app.services import model_server

    fake = FakeServer(str(artifacts_dir / "models"))
    model_server.set_model_server(fake)
    return engine, fake


@pytest.fixture()
def client(app_ctx):
    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.services.model_server import get_model_server

    app = create_app()
    app.dependency_overrides[get_model_server] = lambda: app_ctx[1]
    with TestClient(app) as c:
        yield c
