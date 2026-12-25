"""Online inference with the production Spark ML horizon models.

* One local SparkSession per API process, created lazily on the first prediction
  (never per request) and reused; models are loaded once.
* Features are built with trafficflow.horizons, the exact code used at training
  time, so serving cannot drift from training.
* If Java/pyspark are missing, or ENABLE_MODEL_SERVING=false, the server reports
  'unavailable' and POST /predictions/predict answers 503; every other endpoint
  keeps working (stored predictions come from the database).
"""
import logging
import os
import sys
import threading
from datetime import datetime

from app.core.config import get_settings
from app.services import artifacts

log = logging.getLogger(__name__)

HISTORY_HOURS = 172   # covers t-168 for every horizon >= 1 and the t-h-2 lag
HIST_COLS = ["ts", "date", "traffic_volume", "temp_c", "rain_1h", "snow_1h", "clouds_all",
             "weather_main", "weather_description", "is_holiday", "holiday_name"]


class ModelServer:
    def __init__(self, models_dir: str, enabled: bool = True):
        self.models_dir = models_dir
        self.enabled = enabled
        self.state = "not_started" if enabled else "disabled"
        self.error: str | None = None
        self._lock = threading.Lock()
        self._spark = None
        self._models: dict[int, object] = {}
        self._cards: dict[int, dict] = {}

    # ---------------------------------------------------------- discovery (no Spark)
    def production_cards(self) -> dict[int, dict]:
        """Horizon -> card of the production forecast_h* models present on disk."""
        out = {}
        if not os.path.isdir(self.models_dir):
            return out
        for name in os.listdir(self.models_dir):
            if not name.startswith("forecast_h"):
                continue
            card = artifacts.model_card(name)
            if card and str(card.get("status", "")).startswith("production"):
                out[int(card["metrics"]["horizon_h"])] = card
        return dict(sorted(out.items()))

    def status(self) -> dict:
        return {"state": self.state, "error": self.error, "loaded_horizons": sorted(self._models),
                "available_horizons": sorted(self.production_cards())}

    # ---------------------------------------------------------- lifecycle
    def ensure_started(self) -> None:
        if self.state == "ready":
            return
        if not self.enabled:
            raise RuntimeError("model serving disabled (ENABLE_MODEL_SERVING=false)")
        with self._lock:
            if self.state == "ready":
                return
            self.state = "starting"
            try:
                self._import_trafficflow()
                os.environ.setdefault("SPARK_DRIVER_MEMORY", "1g")
                os.environ.setdefault("SPARK_MASTER", "local[1]")
                from pyspark.ml import PipelineModel

                from trafficflow.spark import get_spark

                self._spark = get_spark("trafficflow-api-serving", shuffle_partitions=1)
                self._cards = self.production_cards()
                self._models = {h: PipelineModel.load(os.path.join(self.models_dir, f"forecast_h{h}"))
                                for h in self._cards}
                self.state, self.error = "ready", None
                log.info("model server ready", extra={"event": "model_server_ready"})
            except Exception as e:  # noqa: BLE001 - any failure means 'unavailable', reported to clients
                self.state, self.error = "unavailable", f"{type(e).__name__}: {e}"
                log.warning("model server unavailable: %s", self.error)
                raise RuntimeError(self.error) from e

    def _import_trafficflow(self) -> None:
        try:
            import trafficflow  # noqa: F401
        except ImportError:
            sys.path.insert(0, os.path.join(get_settings().project_root, "src"))
            import trafficflow  # noqa: F401

    def card(self, h: int) -> dict:
        return self._cards[h]

    # ---------------------------------------------------------- inference
    def predict(self, history: list[dict], target_ts: datetime, target_is_holiday: bool, h: int) -> float:
        """history: cleaned observations (HIST_COLS) up to the origin. Returns the forecast for target_ts."""
        self.ensure_started()
        if h not in self._models:
            raise KeyError(h)
        from pyspark.sql import functions as F

        from trafficflow.features import add_calendar_features
        from trafficflow.horizons import add_horizon_features, lag_columns
        from trafficflow.io import CLEAN_SCHEMA_DDL

        df = self._spark.createDataFrame(spark_rows(history, target_ts, target_is_holiday), CLEAN_SCHEMA_DDL)
        feats = add_horizon_features(add_calendar_features(df), h).filter(F.col("ts") == F.lit(target_ts))
        row = feats.first()
        missing = [c for c in lag_columns(h) if row is None or row[c] is None]
        if missing:
            raise ValueError(f"missing history for lag features {missing} (gap in the series before the origin)")
        return float(self._models[h].transform(feats).first()["prediction"])


def spark_rows(history: list[dict], target_ts: datetime, target_is_holiday: bool) -> list[tuple]:
    """Rows in the column order and Python types of trafficflow.io.CLEAN_SCHEMA_DDL: the database
    stores booleans and integers that Spark's schema verification would otherwise reject
    (is_holiday is an int in the pipeline, a boolean in PostgreSQL)."""
    def convert(r: dict) -> tuple:
        out = []
        for c in HIST_COLS:
            v = r.get(c)
            if v is not None and c in _INT_COLS:
                v = int(v)
            elif v is not None and c in _FLOAT_COLS:
                v = float(v)
            out.append(v)
        return tuple(out)

    target = {"ts": target_ts, "date": target_ts.date(), "is_holiday": int(target_is_holiday)}
    return [convert(r) for r in history] + [convert(target)]


_INT_COLS = {"traffic_volume", "clouds_all", "is_holiday"}
_FLOAT_COLS = {"temp_c", "rain_1h", "snow_1h"}


_server: ModelServer | None = None


def get_model_server() -> ModelServer:
    global _server
    if _server is None:
        s = get_settings()
        _server = ModelServer(s.models_dir, s.enable_model_serving)
    return _server


def set_model_server(server: ModelServer) -> None:
    global _server
    _server = server
