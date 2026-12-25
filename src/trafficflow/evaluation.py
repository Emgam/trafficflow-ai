"""Forecast evaluation: naive baselines, residual analysis, prediction intervals."""
from typing import Dict, List, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import LABEL
from .modeling import regression_metrics

PROFILE_KEYS = ["dayofweek", "hour", "is_holiday"]


# ----------------------------------------------------------------- baselines
def with_baselines(train: DataFrame, target: DataFrame, columns: Dict[str, str]) -> DataFrame:
    """Add naive forecasts to `target`:
    - pred_profil: mean volume per (day of week, hour, holiday) learned on `train`
      (falls back to the train mean for unseen cells);
    - one column per entry of `columns` = {pred_col: lag_col}, i.e. persistence
      forecasts read from an existing lag column (cast to double)."""
    profile = train.groupBy(*PROFILE_KEYS).agg(F.avg(LABEL).alias("pred_profil"))
    overall = train.agg(F.avg(LABEL)).first()[0]
    out = (target.join(profile, PROFILE_KEYS, "left")
                 .withColumn("pred_profil", F.coalesce("pred_profil", F.lit(overall))))
    for pred_col, lag_col in columns.items():
        out = out.withColumn(pred_col, F.col(lag_col).cast("double"))
    return out


def baseline_metrics(df_with_baselines: DataFrame, names: Dict[str, str]) -> Dict[str, Dict[str, float]]:
    """names = {display name: prediction column}."""
    return {name: regression_metrics(df_with_baselines, col) for name, col in names.items()}


# ----------------------------------------------------------------- residuals
def day_type(df: DataFrame) -> DataFrame:
    return df.withColumn("type_jour", F.when(F.col("is_holiday") == 1, "férié")
                         .when(F.col("is_weekend") == 1, "week-end").otherwise("ouvré"))


def period(df: DataFrame) -> DataFrame:
    """Calendar quarter of the observation, e.g. 2018-T1."""
    return df.withColumn("periode", F.concat(F.year("ts").cast("string"), F.lit("-T"),
                                             F.quarter("ts").cast("string")))


def breakdown(pred_df: DataFrame, pred_col: str, by: str, label: str = LABEL) -> List[Dict]:
    """Error per group: n, MAE, RMSE and bias (mean of prediction - actual; > 0 = over-forecast)."""
    err = F.col(pred_col) - F.col(label)
    rows = (pred_df.groupBy(by)
            .agg(F.count("*").alias("n"), F.avg(F.abs(err)).alias("mae"),
                 F.sqrt(F.avg(err * err)).alias("rmse"), F.avg(err).alias("biais"))
            .orderBy(by).collect())
    return [{by: r[by], "n": r["n"], "mae": round(r["mae"], 1), "rmse": round(r["rmse"], 1),
             "biais": round(r["biais"], 1)} for r in rows]


def residual_summary(pred_df: DataFrame, pred_col: str, label: str = LABEL) -> Dict[str, float]:
    """Distribution of residuals (actual - prediction)."""
    res = F.col(label) - F.col(pred_col)
    qs = [0.05, 0.25, 0.5, 0.75, 0.95]
    r = pred_df.agg(F.avg(res).alias("mean"), F.stddev(res).alias("std"),
                    F.percentile_approx(res, qs, 10000).alias("q")).first()
    out = {"moyenne": round(r["mean"], 1), "ecart_type": round(r["std"], 1)}
    out.update({f"p{int(q * 100)}": round(float(v), 1) for q, v in zip(qs, r["q"])})
    return out


def residual_report(pred_df: DataFrame, pred_col: str) -> Dict:
    """Standard breakdowns used for every forecasting model."""
    df = period(day_type(pred_df))
    return {"distribution": residual_summary(df, pred_col),
            "par_heure": breakdown(df, pred_col, "hour"),
            "par_type_jour": breakdown(df, pred_col, "type_jour"),
            "par_mois": breakdown(df, pred_col, "month"),
            "par_periode": breakdown(df, pred_col, "periode")}


# ----------------------------------------------------------------- intervals
def conformal_halfwidths(val_pred: DataFrame, pred_col: str = "prediction", coverage: float = 0.9,
                         by: str = "hour", label: str = LABEL) -> Dict:
    """Split-conformal interval half-widths from VALIDATION residuals: the
    `coverage` quantile of |actual - prediction|, globally and per `by` group
    (errors are much larger at rush hours than at night). Assumes validation
    errors are representative of future errors; coverage is checked on test."""
    abs_res = F.abs(F.col(label) - F.col(pred_col))
    glob = val_pred.agg(F.percentile_approx(abs_res, coverage, 10000)).first()[0]
    per = {r[by]: float(r["q"]) for r in val_pred.groupBy(by)
           .agg(F.percentile_approx(abs_res, coverage, 10000).alias("q")).collect()}
    return {"couverture_cible": coverage, "global": float(glob), "par_" + by: per, "groupe": by}


def with_intervals(pred_df: DataFrame, halfwidths: Dict, pred_col: str = "prediction") -> DataFrame:
    by = halfwidths["groupe"]
    per = halfwidths["par_" + by]
    mapping = F.create_map(*[x for k, v in per.items() for x in (F.lit(k), F.lit(v))])
    hw = F.coalesce(mapping[F.col(by)], F.lit(halfwidths["global"]))
    return (pred_df.withColumn("pi_low", F.greatest(F.col(pred_col) - hw, F.lit(0.0)))
                   .withColumn("pi_high", F.col(pred_col) + hw))


def interval_coverage(df_with_intervals: DataFrame, label: str = LABEL) -> Dict[str, float]:
    r = df_with_intervals.agg(
        F.avg(((F.col(label) >= F.col("pi_low")) & (F.col(label) <= F.col("pi_high"))).cast("double")).alias("c"),
        F.avg(F.col("pi_high") - F.col("pi_low")).alias("w")).first()
    return {"couverture_observee": round(r["c"], 4), "largeur_moyenne": round(r["w"], 1)}


def keep(d: Dict, keys: Sequence[str]) -> Dict:
    return {k: d[k] for k in keys if k in d}
