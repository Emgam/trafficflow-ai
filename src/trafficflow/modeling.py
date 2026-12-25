"""Volume regression with Spark ML: pipelines, hyper-parameter search, metrics."""
import itertools
import logging
import time
from dataclasses import dataclass
from typing import Callable, Dict, Iterator, List, Tuple

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import LABEL, VALID_START
from .model_selection import best_per_family, select_overall

log = logging.getLogger(__name__)

ESTIMATORS = {"LinearRegression": LinearRegression, "RandomForest": RandomForestRegressor,
              "GBT": GBTRegressor}


def regression_metrics(pred_df: DataFrame, col: str = "prediction", label: str = LABEL) -> Dict[str, float]:
    ev = RegressionEvaluator(labelCol=label, predictionCol=col)
    out = {m: round(ev.setMetricName(m).evaluate(pred_df), 4) for m in ("rmse", "mae", "r2")}
    # MAPE only on hours with significant volume (> 500 veh/h): small night-time
    # denominators would otherwise dominate
    out["mape_pct_vol>500"] = round(pred_df.filter(F.col(label) > 500).agg(
        F.avg(F.abs(F.col(col) - F.col(label)) / F.col(label))).first()[0] * 100, 2)
    return out


def encoding_stages(num_cols: List[str], features_col: str = "features", cat_col: str = "weather_main") -> list:
    """Index + one-hot the weather category (unseen categories kept), then assemble.
    Output column names stay weather_idx / weather_ohe whatever `cat_col` is, so
    feature_importance groups them the same way."""
    return [StringIndexer(inputCol=cat_col, outputCol="weather_idx", handleInvalid="keep"),
            OneHotEncoder(inputCols=["weather_idx"], outputCols=["weather_ohe"], handleInvalid="keep"),
            VectorAssembler(inputCols=num_cols + ["weather_ohe"], outputCol=features_col, handleInvalid="keep")]


def build_pipeline(num_cols: List[str], estimator, scale: bool = False, cat_col: str = "weather_main") -> Pipeline:
    stages = encoding_stages(num_cols, "features_raw" if scale else "features", cat_col)
    if scale:
        stages.append(StandardScaler(inputCol="features_raw", outputCol="features", withMean=True))
    stages.append(estimator)
    return Pipeline(stages=stages)


def candidates() -> Iterator[Tuple[str, dict, bool]]:
    """Deliberately compact search space (local compute time). Yields (family, params, scale)."""
    yield "LinearRegression", {"regParam": 0.1, "elasticNetParam": 0.0}, True
    for d, n in itertools.product([8, 12], [60]):
        yield "RandomForest", {"maxDepth": d, "numTrees": n, "subsamplingRate": 0.8}, False
    for d, it in itertools.product([5, 8], [80]):
        yield "GBT", {"maxDepth": d, "maxIter": it, "stepSize": 0.1}, False


def make_estimator(name: str, params: dict):
    common = dict(featuresCol="features", labelCol=LABEL)
    if name != "LinearRegression":
        common["seed"] = 42
    return ESTIMATORS[name](**common, **params)


@dataclass
class ScenarioResult:
    search: List[dict]                 # every candidate with its validation metrics
    final: Dict[str, dict]             # best setting per family: params, validation, test metrics
    best: str                          # family selected on validation RMSE
    fitted: Dict[str, Tuple[PipelineModel, DataFrame]]  # family -> (model fit on full train, test preds)
    val_predictions: DataFrame         # validation predictions of the selected setting (fit on fit part)

    @property
    def best_model(self) -> PipelineModel:
        return self.fitted[self.best][0]

    @property
    def best_test_predictions(self) -> DataFrame:
        return self.fitted[self.best][1]


def tune_select_fit(tag: str, num_cols: List[str], train: DataFrame, test: DataFrame,
                    cat_col: str = "weather_main",
                    candidates_fn: Callable[[], Iterator[Tuple[str, dict, bool]]] = candidates,
                    valid_start: str = VALID_START) -> ScenarioResult:
    """Tune on validation (train rows from `valid_start`), refit each family's best
    setting on the full train, evaluate once on test, and select the final model on
    VALIDATION RMSE (docs/PROJECT_AUDIT.md, L1)."""
    log.info("\n=== Scénario %s : %d variables numériques ===", tag, len(num_cols))
    fit_part = train.filter(F.col("ts") < valid_start).cache()
    val_part = train.filter(F.col("ts") >= valid_start).cache()
    results, val_runs, val_preds = [], [], {}
    for i, (name, params, scale) in enumerate(candidates_fn()):
        t0 = time.time()
        model = build_pipeline(num_cols, make_estimator(name, params), scale, cat_col).fit(fit_part)
        pred = model.transform(val_part)
        m = regression_metrics(pred)
        dt = round(time.time() - t0, 1)
        log.info("  [validation] %s %s -> RMSE %s  (%ss)", name, params, m["rmse"], dt)
        results.append({"modele": name, "params": params, "validation": m, "duree_s": dt})
        val_runs.append((name, params, m, (scale, i)))
        val_preds[i] = pred
    best_fam = best_per_family(val_runs, "rmse")

    final, fitted = {}, {}
    for name, (params, val_m, (scale, _)) in best_fam.items():
        t0 = time.time()
        model = build_pipeline(num_cols, make_estimator(name, params), scale, cat_col).fit(train)
        pred = model.transform(test).cache()
        final[name] = {"params": params, "validation": val_m, "test": regression_metrics(pred),
                       "duree_entrainement_s": round(time.time() - t0, 1)}
        fitted[name] = (model, pred)
        log.info("  [test] %s: %s", name, final[name]["test"])
    best = select_overall(best_fam, "rmse")
    log.info("  -> meilleur modèle scénario %s (critère : RMSE de validation) : %s", tag, best)
    best_val_pred = val_preds[best_fam[best][2][1]].cache()
    best_val_pred.count()  # materialise before the fit/validation caches are released
    fit_part.unpersist()
    val_part.unpersist()
    return ScenarioResult(results, final, best, fitted, best_val_pred)


def run_scenario(tag: str, num_cols: List[str], train: DataFrame, test: DataFrame):
    """Backward-compatible tuple form of tune_select_fit: (search, final, best, fitted)."""
    r = tune_select_fit(tag, num_cols, train, test)
    return r.search, r.final, r.best, r.fitted


def feature_names(df: DataFrame, features_col: str = "features") -> List[str]:
    """Names of the slots of an assembled vector, read from Spark ML attribute
    metadata (robust to the VectorAssembler input order, audit item A6)."""
    attrs = df.schema[features_col].metadata["ml_attr"]["attrs"]
    slots = sorted((a["idx"], a["name"]) for group in attrs.values() for a in group)
    return [name for _, name in slots]


def feature_importance(model: PipelineModel, transformed: DataFrame) -> Dict[str, float]:
    """Impurity importances of a tree model, weather one-hot slots grouped into one line.
    `transformed` is any output of model.transform (used for the vector metadata)."""
    est = model.stages[-1]
    if not hasattr(est, "featureImportances"):
        return {}
    imp = est.featureImportances.toArray()
    names = feature_names(transformed, est.getFeaturesCol())
    d = dict(zip(names, imp))
    weather = sum(v for k, v in d.items() if k.startswith("weather_ohe"))
    d = {k: v for k, v in d.items() if not k.startswith("weather_ohe")}
    d["weather_main (toutes catégories)"] = weather
    return dict(sorted(((k, round(float(v), 4)) for k, v in d.items()), key=lambda kv: -kv[1]))
