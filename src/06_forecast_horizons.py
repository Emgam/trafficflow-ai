"""
Étape 2 bis : prévision directe à plusieurs horizons (h = 1, 3, 6, 24 heures).

Pour chaque horizon h, un modèle distinct est entraîné avec UNIQUEMENT
l'information disponible à l'instant d'émission t - h (voir trafficflow.horizons) :
calendrier de l'heure cible, volumes à t-h, t-h-1, t-h-2, t-24 (si h < 24), t-168,
et la météo OBSERVÉE À L'ORIGINE (pas de météo de l'heure cible : le jeu de
données ne contient pas de prévisions météo).

Pour chaque horizon :
  - bases naïves : profil moyen, persistance (valeur à t-h), saisonnière h-24, h-168 ;
  - sélection du modèle sur la validation (avr.-sept. 2017), évaluation unique sur le test ;
  - intervalles de prévision à 90 % (conformes, calibrés sur la validation, par heure) ;
  - analyse des résidus (heure, type de jour, mois, trimestre) ;
  - fiche modèle + porte de promotion -> models/forecast_h{h}.

Entrée  : data/traffic_features.parquet (étape 1)
Sorties : models/forecast_h*/, outputs/metrics/forecast_horizons.json,
          outputs/figures/pred_horizons_rmse.png, outputs/figures/pred_horizons_semaine.png
"""
import argparse
import itertools
import os

from pyspark.sql import functions as F

from trafficflow.cli import run_cli
from trafficflow.config import FEATURES_PARQUET, LABEL, MET_DIR, RAW_CSV, TRAIN_END, VALID_START
from trafficflow.evaluation import (
    baseline_metrics,
    conformal_halfwidths,
    interval_coverage,
    residual_report,
    with_baselines,
    with_intervals,
)
from trafficflow.horizons import (
    HORIZONS,
    ORIGIN_WEATHER_CAT,
    add_horizon_features,
    baseline_columns,
    feature_columns,
    lag_columns,
)
from trafficflow.io import load_json, require, save_json
from trafficflow.model_card import build_card
from trafficflow.model_store import promote_if_better, save_candidate
from trafficflow.modeling import feature_importance, tune_select_fit
from trafficflow.spark import get_spark
from trafficflow.viz import INK2, SERIES, plt, save

BASELINE_NAMES = {"Profil moyen (jour, heure, férié)": "pred_profil",
                  "Persistance (valeur à t-h)": "pred_persistance",
                  "Saisonnière jour (t-24)": "pred_h24",
                  "Saisonnière semaine (t-168)": "pred_h168"}
WEEK = ("2018-03-05", "2018-03-12")


def horizon_candidates():
    """Same families as 02_prediction.py, slightly smaller grid (4 horizons to train)."""
    yield "LinearRegression", {"regParam": 0.1, "elasticNetParam": 0.0}, True
    for d in (8, 12):
        yield "RandomForest", {"maxDepth": d, "numTrees": 60, "subsamplingRate": 0.8}, False
    for d, it in itertools.product([5], [80]):
        yield "GBT", {"maxDepth": d, "maxIter": it, "stepSize": 0.1}, False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--horizons", default=",".join(map(str, HORIZONS)),
                    help="liste d'horizons en heures, ex. 1,3,6,24")
    a = ap.parse_args()
    horizons = sorted({int(h) for h in a.horizons.split(",")})

    require(FEATURES_PARQUET, "01_eda_preparation.py")
    spark = get_spark("06-Horizons")
    cal = spark.read.parquet(FEATURES_PARQUET).cache()

    results, weeks = {}, {}
    for h in horizons:
        num = feature_columns(h)
        df = add_horizon_features(cal, h)
        train = df.filter(F.col("ts") < TRAIN_END).dropna(subset=lag_columns(h)).cache()
        test = df.filter(F.col("ts") >= TRAIN_END).dropna(subset=lag_columns(h)).cache()
        n_train, n_test = train.count(), test.count()

        bcols = baseline_columns(h)
        base_test = baseline_metrics(with_baselines(train, test, bcols), BASELINE_NAMES)
        fit_part, val_part = train.filter(F.col("ts") < VALID_START), train.filter(F.col("ts") >= VALID_START)
        base_val = baseline_metrics(with_baselines(fit_part, val_part, bcols), BASELINE_NAMES)
        for k, v in base_test.items():
            print(f"  [h+{h}] [base] {k}: {v}")

        r = tune_select_fit(f"h+{h}", num, train, test, cat_col=ORIGIN_WEATHER_CAT,
                            candidates_fn=horizon_candidates)
        hw = conformal_halfwidths(r.val_predictions)
        test_pi = with_intervals(r.best_test_predictions, hw)
        cov = interval_coverage(test_pi)
        print(f"  [h+{h}] intervalles 90 % : {cov}")
        imp = feature_importance(r.best_model, r.best_test_predictions)
        best_base = min(base_test, key=lambda k: base_test[k]["rmse"])
        gain = 1 - r.final[r.best]["test"]["rmse"] / base_test[best_base]["rmse"]

        name = f"forecast_h{h}"
        card = build_card(
            name, f"regression directe (volume à t, émise à t-{h} h)", num + [ORIGIN_WEATHER_CAT],
            r.final[r.best]["params"],
            {"famille": r.best, "horizon_h": h, "validation": r.final[r.best]["validation"],
             "test": r.final[r.best]["test"], "bases_test": base_test,
             "intervalles": {**hw, **cov}, "importance": imp},
            RAW_CSV, {"train_end": TRAIN_END, "valid_start": VALID_START, "train": n_train, "test": n_test},
            spark.version,
            notes=["aucune information postérieure à t-h ; météo observée à l'origine t-h"])
        save_candidate(name, r.best_model, card)
        decision = promote_if_better(name, card, base_val)

        results[str(h)] = {
            "variables": num + [ORIGIN_WEATHER_CAT], "n_train": n_train, "n_test": n_test,
            "bases_naives": base_test, "bases_naives_validation": base_val,
            "recherche": r.search, "final": r.final, "meilleur": r.best,
            "gain_vs_meilleure_base_test": round(gain, 4), "meilleure_base_test": best_base,
            "intervalles_90": {**hw, **cov}, "importance": imp,
            "residus_test": residual_report(r.best_test_predictions, "prediction"),
            "promotion": decision,
        }
        weeks[h] = (test_pi.filter((F.col("ts") >= WEEK[0]) & (F.col("ts") < WEEK[1]))
                    .select("ts", LABEL, "prediction", "pi_low", "pi_high").orderBy("ts").toPandas())
        train.unpersist()
        test.unpersist()

    # Reference: scenario B of 02_prediction.py is h+1 WITH the observed weather of t (oracle)
    ref = None
    if os.path.exists(os.path.join(MET_DIR, "prediction_metrics.json")):
        pm = load_json("prediction_metrics.json")
        ref = {"scenario_B_meteo_oracle": pm["scenario_B"]["final"][pm["scenario_B"]["meilleur"]]["test"]}

    save_json({"horizons": results, "reference_h1_meteo_oracle": ref,
               "methode": "modèles directs par horizon ; sélection sur la validation ; intervalles conformes "
                          "(quantile 90 % des |résidus| de validation par heure)"},
              "forecast_horizons.json")

    # ---------------- Figures ----------------
    hs = [int(h) for h in results]
    fig, ax = plt.subplots(figsize=(7.5, 4))
    ax.plot(hs, [results[str(h)]["final"][results[str(h)]["meilleur"]]["test"]["rmse"] for h in hs],
            marker="o", color=SERIES[1], label="Meilleur modèle (choisi en validation)")
    for i, b in enumerate(BASELINE_NAMES):
        ax.plot(hs, [results[str(h)]["bases_naives"][b]["rmse"] for h in hs], marker=".", linewidth=1,
                linestyle="--", color=[SERIES[0], "#9c9c9c", SERIES[2], SERIES[3]][i], label=b)
    ax.set(title="Erreur de prévision selon l'horizon (année de test)", xlabel="Horizon (heures)",
           ylabel="RMSE (véhicules / heure)", xticks=hs)
    ax.legend(fontsize=8)
    save(fig, "pred_horizons_rmse.png")

    shown = [h for h in (1, 6, 24) if h in weeks and len(weeks[h])]
    if shown:
        fig, axes = plt.subplots(len(shown), 1, figsize=(11, 2.6 * len(shown)), sharex=True, squeeze=False)
        for ax, h in zip(axes[:, 0], shown):
            w = weeks[h]
            ax.fill_between(w.ts, w.pi_low, w.pi_high, color=SERIES[1], alpha=0.18, linewidth=0,
                            label="Intervalle 90 %")
            ax.plot(w.ts, w[LABEL], color="#191919", linewidth=1.2, label="Réel")
            ax.plot(w.ts, w.prediction, color=SERIES[1], linewidth=1.2, label=f"Prévu à h+{h}")
            ax.set_ylabel("Véh./h")
            ax.set_title(f"Horizon {h} h", fontsize=10, loc="left", color=INK2)
            ax.legend(ncol=3, loc="upper right", fontsize=8)
        fig.suptitle("Une semaine de test : prévisions directes et intervalles à 90 %", fontweight="bold")
        save(fig, "pred_horizons_semaine.png")
    spark.stop()


if __name__ == "__main__":
    run_cli(main)
