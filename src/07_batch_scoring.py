"""
Étape 4 : scoring par lot de l'année de test avec les modèles DE PRODUCTION.

Sépare l'inférence de l'entraînement : les scripts 02/03/06 entraînent et
promeuvent ; ce script applique les modèles promus (models/<nom>) à l'année de
test et écrit des résultats horaires, chargés ensuite en base par l'API
(backend/app/etl/load_outputs.py).

Sorties (data/results/) :
  forecasts_test.parquet   prévisions horaires : forecast_h{1,3,6,24} (+ intervalles 90 %), pred_A, pred_B
  congestion_test.parquet  niveau observé (quantiles) et niveau prédit par le classifieur
  anomalies_test.parquet   écarts |z| >= seuil au profil habituel (jour, heure, férié)
"""
import os

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from trafficflow.cli import run_cli
from trafficflow.config import DATA_DIR, FEATURES_PARQUET, LABEL, MODEL_DIR, PROFILE_PARQUET, TRAIN_END
from trafficflow.congestion import level_expr, with_zscore
from trafficflow.evaluation import with_intervals
from trafficflow.features import LAG_COLS
from trafficflow.horizons import HORIZONS, add_horizon_features, lag_columns
from trafficflow.io import load_json, require
from trafficflow.model_card import read_card
from trafficflow.spark import get_spark

RESULTS_DIR = os.path.join(DATA_DIR, "results")


def _version(card: dict | None) -> str:
    return (card or {}).get("created_at") or "legacy"


def score_forecasts(spark, feats):
    parts = []
    test = feats.filter(F.col("ts") >= TRAIN_END)
    for h in HORIZONS:
        name = f"forecast_h{h}"
        path = os.path.join(MODEL_DIR, name)
        card = read_card(path)
        if not os.path.isdir(path) or not card or not str(card.get("status", "")).startswith("production"):
            print(f"  [skip] {name} : pas de modèle de production")
            continue
        df = add_horizon_features(feats, h).filter(F.col("ts") >= TRAIN_END).dropna(subset=lag_columns(h))
        pred = PipelineModel.load(path).transform(df)
        iv = card["metrics"].get("intervalles")
        if iv:
            iv = {**iv, "par_hour": {int(k): v for k, v in iv["par_hour"].items()}}
            pred = with_intervals(pred, iv)
        else:
            none = F.lit(None).cast("double")
            pred = pred.withColumn("pi_low", none).withColumn("pi_high", none)
        parts.append(pred.select(F.lit(name).alias("model_name"), F.lit(_version(card)).alias("model_version"),
                                 F.lit(h).alias("horizon_h"),
                                 (F.col("ts") - F.expr(f"INTERVAL {h} HOURS")).alias("origin_ts"),
                                 F.col("ts").alias("target_ts"), F.col("prediction").alias("predicted_volume"),
                                 "pi_low", "pi_high", F.col(LABEL).alias("actual_volume")))
        print(f"  [ok] {name}")
    # Scenario models (h+1 with observed weather of the target hour: oracle, see audit L2)
    test_b = test.dropna(subset=LAG_COLS)
    for name in ("pred_A", "pred_B"):
        path = os.path.join(MODEL_DIR, name)
        if not os.path.isdir(path):
            continue
        card = read_card(path)
        pred = PipelineModel.load(path).transform(test_b)
        none = F.lit(None).cast("double")
        parts.append(pred.select(F.lit(name).alias("model_name"), F.lit(_version(card)).alias("model_version"),
                                 F.lit(1).alias("horizon_h"),
                                 (F.col("ts") - F.expr("INTERVAL 1 HOURS")).alias("origin_ts"),
                                 F.col("ts").alias("target_ts"), F.col("prediction").alias("predicted_volume"),
                                 none.alias("pi_low"), none.alias("pi_high"), F.col(LABEL).alias("actual_volume")))
        print(f"  [ok] {name}")
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def main():
    require(FEATURES_PARQUET, "01_eda_preparation.py")
    require(PROFILE_PARQUET, "03_congestion.py")
    spark = get_spark("07-BatchScoring")
    feats = spark.read.parquet(FEATURES_PARQUET).cache()
    cfg = load_json("congestion_config.json")
    th, zth = cfg["thresholds"], cfg["z_threshold"]
    os.makedirs(RESULTS_DIR, exist_ok=True)

    fc = score_forecasts(spark, feats)
    fc.write.mode("overwrite").parquet(os.path.join(RESULTS_DIR, "forecasts_test.parquet"))
    print("  prévisions :", {r["model_name"]: r["count"] for r in fc.groupBy("model_name").count().collect()})

    test = feats.filter(F.col("ts") >= TRAIN_END)
    clf_path = os.path.join(MODEL_DIR, "congestion_clf")
    clf_card = read_card(clf_path)
    cong = (PipelineModel.load(clf_path).transform(test.dropna(subset=LAG_COLS))
            .select("ts", LABEL, level_expr(LABEL, th).cast("int").alias("observed_level"),
                    F.col("pred_level").cast("int").alias("predicted_level"))
            .withColumn("model_version", F.lit(_version(clf_card))))
    cong.write.mode("overwrite").parquet(os.path.join(RESULTS_DIR, "congestion_test.parquet"))

    an = (with_zscore(test, spark.read.parquet(PROFILE_PARQUET))
          .filter(F.abs(F.col("z")) >= zth)
          .select("ts", LABEL, F.col("mu").alias("expected_volume"),
                  F.greatest(F.col("sigma"), F.lit(1.0)).alias("expected_std"), F.col("z").alias("z_score"),
                  F.when(F.col("z") < 0, "drop").otherwise("spike").alias("anomaly_type"),
                  F.lit("zscore_profile").alias("method"), F.lit(float(zth)).alias("threshold"),
                  "weather_main", "holiday_name"))
    an.write.mode("overwrite").parquet(os.path.join(RESULTS_DIR, "anomalies_test.parquet"))
    print(f"  congestion : {cong.count()} heures ; anomalies : {an.count()}")
    spark.stop()


if __name__ == "__main__":
    run_cli(main)
