"""
Étape 3 : identification des niveaux et des situations de congestion.

1. Définition des niveaux (Fluide / Modéré / Dense / Congestionné)
   - méthode retenue : seuils sur les quantiles du volume du train (P50, P75, P90),
     simples, interprétables et stables ;
   - méthode de contrôle non supervisée : KMeans (k=4) sur le volume, choix de k
     par score silhouette, comparaison des frontières.
2. Prédiction du niveau à h+1
   - classifieur Random Forest (Spark ML) entraîné directement sur les niveaux ;
   - niveau déduit de la régression (prédiction du volume -> seuils).
3. Détection de situations anormales : écart standardisé (z-score) entre le
   volume observé et le profil habituel (jour, heure, férié). Un volume très
   inférieur à l'habituel aux heures de pointe signale un incident / une
   congestion sévère (débit qui s'effondre), un volume très supérieur un pic
   inhabituel.

Sorties : models/congestion_clf, outputs/metrics/congestion_*.json,
          outputs/figures/cong_*.png
"""
import os

import numpy as np
from matplotlib.colors import LinearSegmentedColormap
from pyspark.sql import functions as F

from trafficflow.cli import run_cli
from trafficflow.config import (
    FEATURES_PARQUET,
    LABEL,
    LEVEL_NAMES,
    MODEL_DIR,
    PROFILE_PARQUET,
    RAW_CSV,
    TEST_PREDICTIONS_PARQUET,
    TRAIN_END,
    Z_THRESHOLD,
)
from trafficflow.congestion import (
    build_level_classifier,
    build_profile,
    class_metrics,
    kmeans_check,
    level_expr,
    quantile_thresholds,
    with_class_weights,
    with_zscore,
)
from trafficflow.features import FEATURES_B, LAG_COLS
from trafficflow.io import require, save_json
from trafficflow.model_card import build_card, write_card
from trafficflow.spark import get_spark
from trafficflow.viz import INK2, LEVEL_COLORS, SEQ, SERIES, plt, save


def plot_confusion(cm, title, name):
    cm = np.array(cm, dtype=float)
    norm = cm / cm.sum(axis=1, keepdims=True).clip(min=1)
    fig, ax = plt.subplots(figsize=(5.2, 4.4))
    ax.imshow(norm, cmap=LinearSegmentedColormap.from_list("s", ["#ffffff"] + SEQ), vmin=0, vmax=1)
    for i in range(4):
        for j in range(4):
            ax.text(j, i, f"{norm[i, j]:.0%}\n({int(cm[i, j])})", ha="center", va="center", fontsize=8,
                    color="white" if norm[i, j] > 0.55 else "#191919")
    ax.set_xticks(range(4), LEVEL_NAMES, rotation=20); ax.set_yticks(range(4), LEVEL_NAMES)
    ax.grid(False); ax.set(title=title, xlabel="Niveau prédit", ylabel="Niveau réel")
    save(fig, name)


def main():
    require(FEATURES_PARQUET, "01_eda_preparation.py")
    spark = get_spark("03-Congestion")
    df = spark.read.parquet(FEATURES_PARQUET)
    train_all = df.filter(F.col("ts") < TRAIN_END).cache()
    test_all = df.filter(F.col("ts") >= TRAIN_END).cache()

    # ------------------------------------------------------------------ #
    # 1a. a. Quantile thresholds:
    # ------------------------------------------------------------------ #
    th = quantile_thresholds(train_all)
    print("Seuils (P50, P75, P90) :", th)

    # ------------------------------------------------------------------ #
    # 1b. KMeans sur le volume (contrôle non supervisé)
    # ------------------------------------------------------------------ #
    sil, centers, km_bounds = kmeans_check(train_all)
    print("Silhouette par k :", sil, "| centres k=4 :", [round(c) for c in centers])

    # Agreement: quantiles vs KMeans
    lv = (train_all.withColumn("lvl_q", level_expr(LABEL, th))
          .withColumn("lvl_km", level_expr(LABEL, km_bounds)))
    agree = lv.filter("lvl_q = lvl_km").count() / lv.count()
    dist_q = {LEVEL_NAMES[int(r[0])]: r[1] for r in lv.groupBy("lvl_q").count().orderBy("lvl_q").collect()}
    dist_km = {LEVEL_NAMES[int(r[0])]: r[1] for r in lv.groupBy("lvl_km").count().orderBy("lvl_km").collect()}

    # Levels by hour (chart)
    by_hour = (lv.filter("is_weekend = 0 AND is_holiday = 0").groupBy("hour", "lvl_q").count()
               .toPandas().pivot(index="hour", columns="lvl_q", values="count").fillna(0).sort_index())
    by_hour = by_hour.div(by_hour.sum(axis=1), axis=0)

    fig, ax = plt.subplots(figsize=(9, 3.8))
    bottom = np.zeros(len(by_hour))
    for i in range(4):
        vals = by_hour.get(float(i), by_hour.get(i, 0 * bottom)).values
        ax.bar(by_hour.index, vals, bottom=bottom, color=LEVEL_COLORS[i], label=LEVEL_NAMES[i],
               width=0.85, edgecolor="white", linewidth=1)
        bottom += vals
    ax.set(title="Répartition des niveaux de congestion par heure (jours ouvrés, train)",
           xlabel="Heure", ylabel="Part des heures", xticks=range(0, 24, 2), ylim=(0, 1))
    ax.legend(ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.18))
    save(fig, "cong_niveaux_par_heure.png")

    # Histogramme + seuils
    pdf = train_all.select(LABEL).toPandas()
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ax.hist(pdf[LABEL], bins=70, color="#c7c7c7", edgecolor="white", linewidth=0.4)
    for i, t in enumerate(th):
        ax.axvline(t, color=LEVEL_COLORS[i + 1], linewidth=2)
        ax.text(t, ax.get_ylim()[1] * 0.95, f" P{[50, 75, 90][i]} = {t:.0f}", color=INK2, fontsize=8, va="top")
    for b in km_bounds:
        ax.axvline(b, color=INK2, linewidth=1, linestyle="--")
    ax.set(title="Seuils de congestion : quantiles (traits pleins) vs KMeans k=4 (tirets)",
           xlabel="Véhicules / heure", ylabel="Nombre d'heures")
    save(fig, "cong_seuils.png")

    # ------------------------------------------------------------------ #
    # 2. Predicting the level at h+1 (on test period)
    # ------------------------------------------------------------------ #
    num = FEATURES_B
    train = train_all.dropna(subset=LAG_COLS).withColumn("level", level_expr(LABEL, th))
    test = test_all.dropna(subset=LAG_COLS).withColumn("level", level_expr(LABEL, th))

    # Class weights (high levels are minority classes by construction)
    train = with_class_weights(train)
    clf_model = build_level_classifier(num).fit(train)
    clf_model.write().overwrite().save(os.path.join(MODEL_DIR, "congestion_clf"))
    pred_clf = clf_model.transform(test).cache()
    m_clf = class_metrics(pred_clf)
    print("Classifieur RF :", {k: v for k, v in m_clf.items() if k != "matrice_confusion"})
    write_card(os.path.join(MODEL_DIR, "congestion_clf"), {
        **build_card("congestion_clf", "classification (niveau d'intensité relative, heure t)", num + ["weather_main"],
                     {"numTrees": 100, "maxDepth": 12, "classWeights": "n / (k * n_c)"},
                     {"test": {k: v for k, v in m_clf.items()}, "seuils": th},
                     RAW_CSV, {"train_end": TRAIN_END}, spark.version,
                     notes=["niveaux = quantiles du volume (intensité relative), pas une congestion vérifiée",
                            "pas de porte de promotion pour le classifieur (prévue en phase 7)"]),
        "status": "production (non soumis à la porte de promotion)"})

    # Comparison: volume predicted by the regressions, mapped to levels with the same thresholds
    m_reg = {}
    if os.path.exists(TEST_PREDICTIONS_PARQUET):
        tp = spark.read.parquet(TEST_PREDICTIONS_PARQUET).withColumn("level", level_expr(LABEL, th))
        for col in ("pred_A", "pred_B", "pred_profil"):
            m_reg[col] = class_metrics(tp.withColumn("pred_level", level_expr(col, th)))
            print(f"Niveau via régression {col} :", m_reg[col]["accuracy"], m_reg[col]["f1"])

    plot_confusion(m_clf["matrice_confusion"], "Classifieur Random Forest (test)", "cong_confusion_rf.png")
    if "pred_B" in m_reg:
        plot_confusion(m_reg["pred_B"]["matrice_confusion"], "Régression B → seuils (test)",
                       "cong_confusion_regression.png")

    # ------------------------------------------------------------------ #
    # 3. Anomaly detection (z-score)
    # ------------------------------------------------------------------ #
    prof = build_profile(train_all)
    an = (with_zscore(test_all, prof)
          .withColumn("anomalie", F.when(F.col("z") <= -Z_THRESHOLD, "Chute anormale (incident / congestion sévère)")
                      .when(F.col("z") >= Z_THRESHOLD, "Pic anormal").otherwise(None)))
    an_counts = {r[0]: r[1] for r in an.filter("anomalie IS NOT NULL").groupBy("anomalie").count().collect()}
    an_meteo = (an.filter(F.col("z") <= -Z_THRESHOLD).groupBy("weather_main").count()
                .orderBy(F.desc("count")).limit(6).toPandas())
    top = (an.filter("anomalie IS NOT NULL").orderBy(F.asc("z")).limit(15)
           .select("ts", LABEL, F.round("mu").alias("habituel"), F.round("z", 2).alias("z"),
                   "weather_main", "holiday_name", "anomalie").toPandas())
    print("Anomalies :", an_counts)

    pdf_an = an.select("ts", "z").orderBy("ts").toPandas()
    fig, ax = plt.subplots(figsize=(11, 3.4))
    ax.plot(pdf_an.ts, pdf_an.z, color="#bdbdbd", linewidth=0.5)
    low = pdf_an[pdf_an.z <= -Z_THRESHOLD]; high = pdf_an[pdf_an.z >= Z_THRESHOLD]
    ax.scatter(low.ts, low.z, s=10, color=LEVEL_COLORS[3], label=f"Chute anormale (z ≤ -{Z_THRESHOLD})", zorder=3)
    ax.scatter(high.ts, high.z, s=10, color=SERIES[0], label=f"Pic anormal (z ≥ {Z_THRESHOLD})", zorder=3)
    ax.axhline(-Z_THRESHOLD, color=INK2, linewidth=0.8, linestyle="--")
    ax.axhline(Z_THRESHOLD, color=INK2, linewidth=0.8, linestyle="--")
    ax.set(title="Écart au profil habituel (z-score) sur l'année de test", ylabel="z")
    ax.legend(loc="upper left", ncol=2)
    save(fig, "cong_anomalies.png")

    save_json({"seuils_quantiles": {"P50": th[0], "P75": th[1], "P90": th[2]},
               "kmeans": {"silhouette_par_k": sil, "centres_k4": centers, "frontieres_k4": km_bounds,
                          "concordance_avec_quantiles": round(agree, 4)},
               "repartition_train_quantiles": dist_q, "repartition_train_kmeans": dist_km,
               "classifieur_rf": m_clf, "via_regression": m_reg,
               "anomalies": {"seuil_z": Z_THRESHOLD, "comptes": an_counts,
                             "meteo_des_chutes": an_meteo.to_dict(orient="records"),
                             "top_evenements": top.fillna("").astype(str).to_dict(orient="records")}},
              "congestion_metrics.json")
    save_json({"thresholds": th, "level_names": LEVEL_NAMES, "z_threshold": Z_THRESHOLD},
              "congestion_config.json")
    prof.write.mode("overwrite").parquet(PROFILE_PARQUET)
    spark.stop()


if __name__ == "__main__":
    run_cli(main)
