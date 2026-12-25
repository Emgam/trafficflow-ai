"""Load the batch pipeline outputs into the database (idempotent upserts).

Spark is NOT used here: the pipeline (src/0X_*.py) writes Parquet/JSON, this
loader reads them with pyarrow/pandas and publishes them for the API. This keeps
Spark's analytical processing separate from the transactional API.

    python -m app.etl.load_outputs                    # everything
    python -m app.etl.load_outputs --skip-observations

Inputs (relative to the project root):
    data/traffic_features.parquet            -> traffic_observations (source=historical)
    data/results/forecasts_test.parquet      -> predictions          (source=test_backtest)
    data/results/congestion_test.parquet     -> congestion_classifications
    data/results/anomalies_test.parquet      -> anomalies
    models/**/model_card.json                -> model_metadata, model_evaluations
"""
import argparse
import glob
import logging
import math
import os
import sys
import time
from datetime import datetime

import pandas as pd
from sqlalchemy import Engine
from sqlalchemy.dialects import postgresql, sqlite

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.database.models import (
    Anomaly,
    Base,
    CongestionClassification,
    ModelEvaluation,
    ModelMetadata,
    Prediction,
    SystemEvent,
    TrafficObservation,
)
from app.database.session import get_engine

log = logging.getLogger("app.loader")
# Bind-parameter limits per statement: PostgreSQL 65535, SQLite 32766 (recent builds)
MAX_PARAMS = {"postgresql": 60000, "sqlite": 30000}
OBS_COLS = ["ts", "date", "traffic_volume", "temp_c", "rain_1h", "snow_1h", "clouds_all", "weather_main",
            "weather_description", "is_holiday", "holiday_name", "hour", "dayofweek", "month", "year", "is_weekend"]


def _naive_local(s: pd.Series) -> pd.Series:
    """Spark (session TZ = UTC) stores the dataset's naive wall-clock times as UTC instants:
    converting back to UTC and dropping the zone restores the original values."""
    if getattr(s.dt, "tz", None) is not None:
        return s.dt.tz_convert("UTC").dt.tz_localize(None)
    return s


def _records(df: pd.DataFrame) -> list[dict]:
    out = df.astype(object).where(pd.notna(df), None).to_dict(orient="records")
    for r in out:
        for k, v in r.items():
            if isinstance(v, pd.Timestamp):
                r[k] = v.to_pydatetime()
            elif isinstance(v, float) and math.isnan(v):
                r[k] = None
    return out


def upsert(engine: Engine, table, rows: list[dict], key: list[str]) -> int:
    """INSERT ... ON CONFLICT (key) DO UPDATE, in chunks (PostgreSQL and SQLite)."""
    if not rows:
        return 0
    dialect = engine.dialect.name
    insert = {"postgresql": postgresql.insert, "sqlite": sqlite.insert}.get(dialect)
    if insert is None:
        raise RuntimeError(f"unsupported database dialect {dialect}")
    tbl = table.__table__
    # every column of the table is bound (defaults such as created_at too), not only the dict keys
    chunk_size = max(1, MAX_PARAMS[dialect] // len(tbl.columns))
    n = 0
    with engine.begin() as conn:
        for i in range(0, len(rows), chunk_size):
            chunk = rows[i:i + chunk_size]
            stmt = insert(tbl).values(chunk)
            update = {c.name: stmt.excluded[c.name] for c in tbl.columns
                      if c.name not in key and c.name in chunk[0] and not c.primary_key}
            stmt = stmt.on_conflict_do_update(index_elements=key, set_=update) if update \
                else stmt.on_conflict_do_nothing(index_elements=key)
            conn.execute(stmt)
            n += len(chunk)
    return n


def load_observations(engine: Engine, root: str) -> int:
    df = pd.read_parquet(os.path.join(root, "data", "traffic_features.parquet"), columns=OBS_COLS)
    df["ts"] = _naive_local(df["ts"])
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["is_holiday"] = df["is_holiday"].astype(bool)
    df["is_weekend"] = df["is_weekend"].astype(bool)
    df["source"] = "historical"
    return upsert(engine, TrafficObservation, _records(df), ["ts"])


def load_results(engine: Engine, root: str) -> dict[str, int]:
    res = os.path.join(root, "data", "results")
    counts = {}
    path = os.path.join(res, "forecasts_test.parquet")
    if os.path.exists(path):
        df = pd.read_parquet(path)
        for c in ("origin_ts", "target_ts"):
            df[c] = _naive_local(df[c])
        df["source"] = "test_backtest"
        counts["predictions"] = upsert(engine, Prediction, _records(df),
                                       ["model_name", "model_version", "horizon_h", "target_ts", "source"])
    path = os.path.join(res, "congestion_test.parquet")
    if os.path.exists(path):
        df = pd.read_parquet(path)
        df["ts"] = _naive_local(df["ts"])
        df["source"] = "test_backtest"
        counts["congestion"] = upsert(engine, CongestionClassification, _records(df), ["ts", "model_version", "source"])
    path = os.path.join(res, "anomalies_test.parquet")
    if os.path.exists(path):
        df = pd.read_parquet(path)
        df["ts"] = _naive_local(df["ts"])
        df["source"] = "test_backtest"
        counts["anomalies"] = upsert(engine, Anomaly, _records(df), ["ts", "method", "source"])
    return counts


def _parse_dt(s: str | None) -> datetime | None:
    try:
        return datetime.fromisoformat(s) if s else None
    except ValueError:
        return None


def load_model_cards(engine: Engine, models_dir: str) -> int:
    import json

    meta, evals = [], []
    for path in sorted(glob.glob(os.path.join(models_dir, "*", "model_card.json"))
                       + glob.glob(os.path.join(models_dir, "candidates", "*", "model_card.json"))):
        with open(path, encoding="utf-8") as f:
            card = json.load(f)
        version = card.get("created_at") or "legacy"
        metrics = card.get("metrics") or {}
        meta.append({
            "name": card["name"], "version": version, "task": card.get("task"),
            "status": card.get("status", "unknown"), "family": metrics.get("famille"),
            "horizon_h": metrics.get("horizon_h") or (1 if card["name"] in ("pred_A", "pred_B") else None),
            "trained_at": _parse_dt(card.get("created_at")), "git_revision": (card.get("code") or {}).get("git"),
            "dataset_sha256": (card.get("dataset") or {}).get("sha256"), "features": card.get("features"),
            "params": card.get("params"), "card": card,
            "path": os.path.relpath(os.path.dirname(path), os.path.dirname(models_dir))})
        for split in ("validation", "test"):
            for metric, value in (metrics.get(split) or {}).items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    evals.append({"model_name": card["name"], "model_version": version, "split": split,
                                  "metric": metric[:32], "value": float(value)})
    # A card found both as production and candidate keeps the production status
    meta.sort(key=lambda m: str(m["status"]).startswith("production"))
    dedup = {(m["name"], m["version"]): m for m in meta}
    upsert(engine, ModelMetadata, list(dedup.values()), ["name", "version"])
    # PostgreSQL rejects an upsert that touches the same key twice in one statement
    evals = list({(e["model_name"], e["model_version"], e["split"], e["metric"]): e for e in evals}.values())
    upsert(engine, ModelEvaluation, evals, ["model_name", "model_version", "split", "metric"])
    return len(dedup)


def record_event(engine: Engine, event: str, level: str, details: dict) -> None:
    with engine.begin() as conn:
        conn.execute(SystemEvent.__table__.insert().values(component="loader", event=event, level=level,
                                                           details=details, event_ts=datetime.now().astimezone()))


def run(engine: Engine, root: str, models_dir: str, skip_observations: bool = False) -> dict:
    t0 = time.time()
    counts: dict[str, int] = {}
    try:
        if not skip_observations:
            counts["observations"] = load_observations(engine, root)
        counts.update(load_results(engine, root))
        counts["models"] = load_model_cards(engine, models_dir)
        counts["duration_s"] = round(time.time() - t0, 1)
        record_event(engine, "load_completed", "INFO", counts)
        log.info("load completed %s", counts, extra={"event": "load_completed"})
        return counts
    except Exception as e:
        # SQLAlchemy errors embed the full statement: keep the first line, capped
        msg = str(e).splitlines()[0][:500] if str(e) else ""
        record_event(engine, "load_failed", "ERROR", {"error": f"{type(e).__name__}: {msg}", **counts})
        raise


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="python -m app.etl.load_outputs")
    ap.add_argument("--skip-observations", action="store_true")
    ap.add_argument("--create-tables", action="store_true",
                    help="create tables without Alembic (tests / throwaway databases only)")
    a = ap.parse_args(argv)
    s = get_settings()
    configure_logging(s.log_level, s.log_json)
    engine = get_engine()
    if a.create_tables:
        Base.metadata.create_all(engine)
    try:
        print(run(engine, s.project_root, s.models_dir, a.skip_observations))
    except FileNotFoundError as e:
        print(f"[ERREUR] fichier manquant : {e.filename} (exécuter d'abord le pipeline src/)", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
