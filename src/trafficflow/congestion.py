"""Traffic-intensity levels, level classifier and z-score anomaly detection.

Important: levels are quantiles of hourly VOLUME learned on the training period
(P50 / P75 / P90). "Congestionné" means "among the 10 % busiest hours", i.e.
relative traffic intensity. It is not verified road congestion: under real
congestion, flow can drop, which the z-score "drop" anomalies try to capture.
"""
from typing import Dict, List, Sequence

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import LABEL, LEVEL_NAMES, LEVEL_QUANTILES
from .levels import level_of  # noqa: F401  (re-exported)
from .modeling import encoding_stages

PROFILE_KEYS = ["dayofweek", "hour", "is_holiday"]


# ----------------------------------------------------------------- levels
def level_expr(col: str, th: Sequence[float]):
    """Spark column: 0..3 level of `col` given the 3 ascending thresholds."""
    return (F.when(F.col(col) < th[0], 0).when(F.col(col) < th[1], 1)
            .when(F.col(col) < th[2], 2).otherwise(3)).cast("double")


def quantile_thresholds(train: DataFrame, quantiles: Sequence[float] = LEVEL_QUANTILES) -> List[float]:
    return train.approxQuantile(LABEL, list(quantiles), 0.001)


def kmeans_check(train: DataFrame, ks=range(2, 7), k_final: int = 4, seed: int = 42):
    """Unsupervised check of the quantile levels: 1-D KMeans on volume.
    Returns (silhouette per k, sorted centres for k_final, boundaries between centres)."""
    vec = VectorAssembler(inputCols=[LABEL], outputCol="v").transform(train)
    sil = {}
    for k in ks:
        km = KMeans(featuresCol="v", k=k, seed=seed).fit(vec)
        sil[k] = round(ClusteringEvaluator(featuresCol="v").evaluate(km.transform(vec)), 4)
    km = KMeans(featuresCol="v", k=k_final, seed=seed).fit(vec)
    centers = sorted(float(c[0]) for c in km.clusterCenters())
    bounds = [(centers[i] + centers[i + 1]) / 2 for i in range(k_final - 1)]
    return sil, centers, bounds


# ----------------------------------------------------------------- classifier
def with_class_weights(df: DataFrame, label: str = "level", weight_col: str = "w") -> DataFrame:
    """Balanced class weights n / (k * n_c): high levels are minority classes by construction."""
    counts = {int(r[0]): r[1] for r in df.groupBy(label).count().collect()}
    n, k = sum(counts.values()), len(counts)
    wexpr = F.create_map(*[x for c, cnt in counts.items() for x in (F.lit(float(c)), F.lit(n / (k * cnt)))])
    return df.withColumn(weight_col, wexpr[F.col(label)])


def build_level_classifier(num_cols: List[str]) -> Pipeline:
    return Pipeline(stages=encoding_stages(num_cols) + [
        RandomForestClassifier(featuresCol="features", labelCol="level", weightCol="w",
                               predictionCol="pred_level", numTrees=100, maxDepth=12, seed=42)])


def class_metrics(df: DataFrame, label: str = "level", pred: str = "pred_level") -> Dict:
    ev = MulticlassClassificationEvaluator(labelCol=label, predictionCol=pred)
    out = {m: round(ev.setMetricName(m).evaluate(df), 4) for m in ("accuracy", "f1", "weightedRecall")}
    n_levels = len(LEVEL_NAMES)
    cm = (df.groupBy(label, pred).count().toPandas()
          .pivot(index=label, columns=pred, values="count")
          .reindex(index=range(n_levels), columns=range(n_levels)).fillna(0))
    cm.index = [int(i) for i in cm.index]
    cm.columns = [int(c) for c in cm.columns]
    out["recall_par_niveau"] = {LEVEL_NAMES[i]: round(float(cm.loc[i, i] / max(cm.loc[i].sum(), 1)), 4)
                                for i in range(n_levels)}
    out["precision_par_niveau"] = {LEVEL_NAMES[i]: round(float(cm.loc[i, i] / max(cm[i].sum(), 1)), 4)
                                   for i in range(n_levels)}
    # Per-level F1 and macro-F1: with imbalanced levels, the weighted "f1" above is
    # dominated by the large "Fluide" class; macro-F1 weighs every level equally.
    f1 = {}
    for i in range(n_levels):
        p, r = out["precision_par_niveau"][LEVEL_NAMES[i]], out["recall_par_niveau"][LEVEL_NAMES[i]]
        f1[LEVEL_NAMES[i]] = round(2 * p * r / (p + r), 4) if p + r else 0.0
    out["f1_par_niveau"] = f1
    out["f1_macro"] = round(sum(f1.values()) / n_levels, 4)
    out["support_par_niveau"] = {LEVEL_NAMES[i]: int(cm.loc[i].sum()) for i in range(n_levels)}
    # "serious" error: off by more than one level (e.g. Fluide predicted for Congestionné)
    tot = cm.values.sum()
    out["erreurs_plus_d_un_niveau_pct"] = round(float(
        sum(cm.loc[i, j] for i in range(n_levels) for j in range(n_levels) if abs(i - j) > 1) / tot * 100), 2)
    out["matrice_confusion"] = cm.astype(int).values.tolist()
    return out


# ----------------------------------------------------------------- anomalies
def build_profile(train: DataFrame) -> DataFrame:
    """Usual volume per (day of week, hour, holiday): mean mu and std sigma on the train period."""
    return train.groupBy(*PROFILE_KEYS).agg(F.avg(LABEL).alias("mu"), F.stddev(LABEL).alias("sigma"))


def with_zscore(df: DataFrame, profile: DataFrame) -> DataFrame:
    """Standardised gap between observed volume and the usual profile.
    sigma is floored at 1 vehicle/hour to avoid division by ~0."""
    return (df.join(profile, PROFILE_KEYS, "left")
              .withColumn("z", (F.col(LABEL) - F.col("mu")) / F.greatest(F.col("sigma"), F.lit(1.0))))
