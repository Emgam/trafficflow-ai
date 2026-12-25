"""Transformations used by the Structured Streaming job (src/05_streaming.py).

They are plain DataFrame -> DataFrame functions so they can be unit-tested on
static DataFrames (withWatermark is a no-op outside streaming).
"""
from typing import Sequence

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import LABEL
from .congestion import level_expr, with_zscore
from .features import LAG_COLS

ALERT_DROP = "CHUTE_ANORMALE"
ALERT_SPIKE = "PIC_ANORMAL"
ALERT_HIGH_LEVEL = "CONGESTION"   # level 3 = top-10 % volume (relative intensity)

SCORED_COLUMNS = ["ts", "traffic_volume", "pred_volume", "modele", "abs_err", "level", "pred_level",
                  "z", "alerte", "weather_main", "holiday_name"]
_MODEL_COLS = ["features", "features_raw", "weather_idx", "weather_ohe"]


def score_observations(cur: DataFrame, model_a: PipelineModel, model_b: PipelineModel,
                       clf: PipelineModel, thresholds: Sequence[float], profile: DataFrame,
                       z_threshold: float) -> DataFrame:
    """Score new observations that already carry calendar + lag features.

    - volume forecast: model B when every lag exists, model A otherwise;
    - observed level (thresholds) and predicted level (RF classifier, or the
      forecast mapped to thresholds when lags are missing);
    - z-score vs the usual profile and alert code.
    """
    has_lags = " AND ".join(f"{c} IS NOT NULL" for c in LAG_COLS)
    full = cur.filter(has_lags)
    partial = cur.filter(f"NOT ({has_lags})")
    pred = (model_b.transform(full).withColumn("modele", F.lit("B"))
            .unionByName(model_a.transform(partial).withColumn("modele", F.lit("A")), allowMissingColumns=True)
            .withColumnRenamed("prediction", "pred_volume")
            .drop(*_MODEL_COLS))
    lvl = clf.transform(full).select("ts", "pred_level")
    res = (pred.join(lvl, "ts", "left")
           .withColumn("level", level_expr(LABEL, thresholds))
           .withColumn("pred_level", F.coalesce("pred_level", level_expr("pred_volume", thresholds))))
    res = (with_zscore(res, profile)
           .withColumn("alerte", F.when(F.col("z") <= -z_threshold, ALERT_DROP)
                       .when(F.col("level") == 3, ALERT_HIGH_LEVEL)
                       .when(F.col("z") >= z_threshold, ALERT_SPIKE))
           .withColumn("abs_err", F.abs(F.col("pred_volume") - F.col(LABEL))))
    return res.select("ts", LABEL, F.round("pred_volume", 1).alias("pred_volume"), "modele", "abs_err",
                      "level", "pred_level", F.round("z", 2).alias("z"), "alerte", "weather_main",
                      "holiday_name")


def window_aggregates(raw: DataFrame, window: str = "3 hours", slide: str = "1 hour",
                      watermark: str = "6 hours") -> DataFrame:
    """Sliding-window volume statistics on event time.

    The raw data has one row per weather condition for some hours: they are
    deduplicated on `ts` first (bounded by the watermark), otherwise those
    hours would weigh 2-3x in the averages (audit item R2)."""
    return (raw.filter(F.col("ts").isNotNull() & F.col(LABEL).isNotNull())
            .withWatermark("ts", watermark)
            .dropDuplicates(["ts"])
            .groupBy(F.window("ts", window, slide))
            .agg(F.avg(LABEL).alias("volume_moyen_3h"),
                 F.max(LABEL).alias("volume_max_3h"),
                 F.count("*").alias("n_releves"))
            .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                    "volume_moyen_3h", "volume_max_3h", "n_releves"))
