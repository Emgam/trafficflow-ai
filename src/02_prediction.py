"""
Étape 2 : prédiction du volume de trafic (régression Spark ML).

Deux scénarios :
  A. « Prévision calendaire » : uniquement calendrier + météo. Peut prédire
     n'importe quelle heure future (si la météo est prévue), sans historique.
  B. « Prévision à court terme (h+1) » : A + volumes passés (h-1, h-24, h-168,
     moyenne 3h, variation). Nécessite le flux récent des capteurs.

Modèles : régression linéaire (référence), Random Forest, Gradient-Boosted Trees.
Bases naïves : profil moyen (jour, heure) appris sur le train ; persistance h-168.
Découpage strictement chronologique ; réglage des hyperparamètres sur les
6 derniers mois du train (validation), puis réentraînement sur tout le train.

Sorties : models/pred_A, models/pred_B (PipelineModel), outputs/metrics/prediction_*.json,
          data/test_predictions.parquet, outputs/figures/pred_*.png
"""
from pyspark.sql import functions as F

from trafficflow.cli import run_cli
from trafficflow.config import FEATURES_PARQUET, LABEL, RAW_CSV, TEST_PREDICTIONS_PARQUET, TRAIN_END, VALID_START
from trafficflow.evaluation import (
    baseline_metrics,
    conformal_halfwidths,
    interval_coverage,
    residual_report,
    with_baselines,
    with_intervals,
)
from trafficflow.features import FEATURES_A, FEATURES_B, LAG_COLS
from trafficflow.io import require, save_json
from trafficflow.model_card import build_card
from trafficflow.model_store import promote_if_better, save_candidate
from trafficflow.modeling import feature_importance, tune_select_fit
from trafficflow.spark import get_spark
from trafficflow.viz import INK2, SERIES, plt, save

BASELINE_COLS = {"pred_h1": "lag_1h", "pred_h24": "lag_24h", "pred_h168": "lag_168h"}
BASELINE_NAMES = {"Profil moyen (jour, heure, férié)": "pred_profil",
                  "Persistance semaine précédente (h-168)": "pred_h168",
                  "Persistance heure précédente (h-1)": "pred_h1",
                  "Persistance jour précédent (h-24)": "pred_h24"}

def main():
    require(FEATURES_PARQUET, "01_eda_preparation.py")
    spark = get_spark("02-Prediction")
    df = spark.read.parquet(FEATURES_PARQUET)
    train_all = df.filter(F.col("ts") < TRAIN_END)
    test_all = df.filter(F.col("ts") >= TRAIN_END)

    # Pour comparer A et B sur exactement les mêmes heures, on garde les
    # lignes où tous les retards existent (perte faible, documentée)
    train = train_all.dropna(subset=LAG_COLS).cache()
    test = test_all.dropna(subset=LAG_COLS).cache()
    split_info = {"train": train.count(), "test": test.count(),
                  "train_periode": [str(x) for x in train.agg(F.min("ts"), F.max("ts")).first()],
                  "test_periode": [str(x) for x in test.agg(F.min("ts"), F.max("ts")).first()],
                  "lignes_ecartees_sans_retards": train_all.count() + test_all.count() - train.count() - test.count()}
    print(split_info)

    # ---------------- baselines ----------------
    # Test: profile learned on the full train. Validation (used by the promotion
    # gate): profile learned on the fit part only, evaluated on the validation part.
    base = with_baselines(train, test, BASELINE_COLS)
    baselines = baseline_metrics(base, BASELINE_NAMES)
    fit_part = train.filter(F.col("ts") < VALID_START)
    val_part = train.filter(F.col("ts") >= VALID_START)
    baselines_val = baseline_metrics(with_baselines(fit_part, val_part, BASELINE_COLS), BASELINE_NAMES)
    for k, v in baselines.items():
        print(f"  [base] {k}: {v}")

    num_A = FEATURES_A
    num_B = FEATURES_B
    rA = tune_select_fit("A (calendrier + météo)", num_A, train, test)
    rB = tune_select_fit("B (+ historique récent)", num_B, train, test)
    resA, finA, bestA, fitA = rA.search, rA.final, rA.best, rA.fitted
    resB, finB, bestB, fitB = rB.search, rB.final, rB.best, rB.fitted

    impA = feature_importance(*fitA[bestA])
    impB = feature_importance(*fitB[bestB])

    # 90 % split-conformal intervals for scenario B (calibrated on validation residuals per hour)
    hw_B = conformal_halfwidths(rB.val_predictions)
    cov_B = interval_coverage(with_intervals(rB.best_test_predictions, hw_B))
    print(f"  [intervalles B] cible 90 % -> couverture test {cov_B}")

    # Residual analysis on the test year
    residus = {"A": residual_report(rA.best_test_predictions, "prediction"),
               "B": residual_report(rB.best_test_predictions, "prediction")}

    # ---------------- model cards + promotion gate ----------------
    split = {"train_end": TRAIN_END, "valid_start": VALID_START, **split_info}
    spark_version = spark.version
    promotion = {}
    for name, r, num, imp, extra in (("pred_A", rA, num_A, impA, {}),
                                     ("pred_B", rB, num_B, impB, {"intervalles": {**hw_B, **cov_B}})):
        card = build_card(
            name, "regression (volume, heure t)", num + ["weather_main"], r.final[r.best]["params"],
            {"famille": r.best, "validation": r.final[r.best]["validation"], "test": r.final[r.best]["test"],
             "importance": imp, **extra},
            RAW_CSV, split, spark_version,
            notes=["météo observée à l'heure t utilisée comme variable (oracle, voir docs/PROJECT_AUDIT.md L2)"])
        save_candidate(name, r.best_model, card)
        promotion[name] = promote_if_better(name, card, baselines_val)

    predA = fitA[bestA][1].select("ts", F.col("prediction").alias("pred_A"))
    predB = fitB[bestB][1].select("ts", F.col("prediction").alias("pred_B"))
    test_pred = (base.select("ts", "date", "hour", "dayofweek", "is_weekend", "is_holiday", "weather_main",
                             LABEL, "pred_profil", "lag_1h", "lag_168h")
                 .join(predA, "ts").join(predB, "ts").orderBy("ts"))
    test_pred.write.mode("overwrite").parquet(TEST_PREDICTIONS_PARQUET)

    # Erreur par heure de la journée (meilleur modèle de chaque scénario)
    by_hour = (test_pred.groupBy("hour").agg(
        F.avg(F.abs(F.col("pred_A") - F.col(LABEL))).alias("mae_A"),
        F.avg(F.abs(F.col("pred_B") - F.col(LABEL))).alias("mae_B"),
        F.avg(F.abs(F.col("pred_profil") - F.col(LABEL))).alias("mae_profil")).orderBy("hour").toPandas())

    save_json({"decoupage": split_info, "bases_naives": baselines,
               "bases_naives_validation": baselines_val,
               "critere_selection": "RMSE de validation (avr.-sept. 2017) ; le test n'est pas utilisé pour choisir",
               "scenario_A": {"variables": num_A + ["weather_main"], "recherche": resA, "final": finA,
                              "meilleur": bestA, "importance": impA},
               "scenario_B": {"variables": num_B + ["weather_main"], "recherche": resB, "final": finB,
                              "meilleur": bestB, "importance": impB,
                              "intervalles_90": {**hw_B, **cov_B}},
               "residus_test": residus,
               "promotion": promotion,
               "mae_par_heure": by_hour.round(1).to_dict(orient="records")}, "prediction_metrics.json")

    # ---------------- Figures ----------------
    # 1. Comparaison RMSE (test)
    rows = [(k, v["rmse"]) for k, v in baselines.items()] + \
           [(f"A · {k}", v["test"]["rmse"]) for k, v in finA.items()] + \
           [(f"B · {k}", v["test"]["rmse"]) for k, v in finB.items()]
    rows.sort(key=lambda r: -r[1])
    fig, ax = plt.subplots(figsize=(8, 4.2))
    colors = [SERIES[1] if r[0].startswith("B") else SERIES[0] if r[0].startswith("A") else "#bdbdbd" for r in rows]
    ax.barh([r[0] for r in rows], [r[1] for r in rows], color=colors, height=0.6)
    for y, r in enumerate(rows):
        ax.text(r[1] + 10, y, f"{r[1]:.0f}", va="center", fontsize=8, color=INK2)
    ax.set(title="RMSE sur l'année de test (plus bas = meilleur)", xlabel="RMSE (véhicules / heure)")
    save(fig, "pred_comparaison_rmse.png")

    # 2. One test week: real against predicted.
    week = test_pred.filter((F.col("ts") >= "2018-03-05") & (F.col("ts") < "2018-03-12")).toPandas()
    if len(week) == 0:
        week = test_pred.limit(168).toPandas()
    fig, ax = plt.subplots(figsize=(11, 3.8))
    ax.plot(week.ts, week[LABEL], color="#191919", linewidth=1.4, label="Réel")
    ax.plot(week.ts, week.pred_A, color=SERIES[0], linewidth=1.4, label=f"A · {bestA}")
    ax.plot(week.ts, week.pred_B, color=SERIES[1], linewidth=1.4, label=f"B · {bestB}")
    ax.set(title="Une semaine de test : volume réel et prédit", ylabel="Véhicules / heure")
    ax.legend(ncol=3, loc="upper right")
    save(fig, "pred_semaine_test.png")

    # 3. MAE per hour
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ax.plot(by_hour.hour, by_hour.mae_profil, color="#9c9c9c", label="Profil moyen")
    ax.plot(by_hour.hour, by_hour.mae_A, color=SERIES[0], label=f"A · {bestA}")
    ax.plot(by_hour.hour, by_hour.mae_B, color=SERIES[1], label=f"B · {bestB}")
    ax.set(title="Erreur absolue moyenne selon l'heure", xlabel="Heure", ylabel="MAE (véh/h)", xticks=range(0, 24, 2))
    ax.legend()
    save(fig, "pred_mae_par_heure.png")

    # 4. Real vs predicted scatter: the points sit close to the diagonal. (B)
    smp = test_pred.select(LABEL, "pred_B").sample(False, 0.3, seed=3).toPandas()
    fig, ax = plt.subplots(figsize=(4.8, 4.6))
    ax.scatter(smp[LABEL], smp.pred_B, s=4, alpha=0.3, color=SERIES[1], linewidths=0)
    lim = max(smp[LABEL].max(), smp.pred_B.max())
    ax.plot([0, lim], [0, lim], color=INK2, linewidth=1, linestyle="--")
    ax.set(title=f"Réel vs prédit (B · {bestB})", xlabel="Réel", ylabel="Prédit")
    save(fig, "pred_reel_vs_predit.png")

    # 5. Feature importance: hour and the lags dominate
    for tag, imp in (("A", impA), ("B", impB)):
        if not imp:
            continue
        items = list(imp.items())[:12][::-1]
        fig, ax = plt.subplots(figsize=(6.5, 4))
        ax.barh([k for k, _ in items], [v for _, v in items], color=SERIES[0 if tag == "A" else 1], height=0.6)
        ax.set(title=f"Importance des variables (scénario {tag})", xlabel="Importance (impureté)")
        save(fig, f"pred_importance_{tag}.png")

    spark.stop()


if __name__ == "__main__":
    run_cli(main)
