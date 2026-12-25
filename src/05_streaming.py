"""
Étape 4 (optionnelle) : traitement en continu avec Spark Structured Streaming.

Deux requêtes tournent sur le même flux (source fichiers stream/input/) :

Q1. « Surveillance » (foreachBatch) — pour chaque micro-lot :
    - nettoyage identique au batch (doublons, valeurs aberrantes, fériés) ;
    - calcul des volumes passés grâce à un historique glissant de 7 jours
      conservé entre les lots (état applicatif) ;
    - prévision du volume (modèle B si l'historique est complet, sinon A) ;
    - niveau de congestion observé (seuils) et prédit (classifieur RF) ;
    - z-score vs profil habituel et génération d'alertes ;
    - écriture en append dans stream/output/surveillance (Parquet).

Q2. « Agrégats glissants » (API streaming native, avec état) :
    fenêtres de 3 h glissant toutes les heures sur le temps de l'événement,
    filigrane (watermark) de 6 h pour borner l'état ;
    sortie stream/output/fenetres (Parquet, mode append).

À la fin : évaluation de la qualité au fil de l'eau (MAE cumulée, exactitude
des niveaux, alertes) -> outputs/metrics/streaming_metrics.json + figures.

Usage :
    python src/05_streaming.py --days 60 --interval 2      # lance aussi le simulateur
    python src/05_streaming.py --no-simulator               # écoute seulement stream/input
"""
import argparse
import os
import shutil
import threading
import time

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from trafficflow import simulator as sim
from trafficflow.cleaning import CLEAN_COLUMNS, clean
from trafficflow.cli import run_cli
from trafficflow.config import (
    FEATURES_PARQUET,
    LEVEL_NAMES,
    MODEL_DIR,
    PROFILE_PARQUET,
    STREAM_CHECKPOINT_DIR,
    STREAM_INPUT_DIR,
    STREAM_OUTPUT_DIR,
)
from trafficflow.features import HISTORY_HOURS, build_features
from trafficflow.io import RAW_SCHEMA, load_json, require, save_json, with_event_time
from trafficflow.spark import get_spark
from trafficflow.streaming import ALERT_DROP, ALERT_HIGH_LEVEL, score_observations, window_aggregates
from trafficflow.viz import LEVEL_COLORS, SERIES, plt, save

OUT = STREAM_OUTPUT_DIR
CKPT = STREAM_CHECKPOINT_DIR


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2017-10-01")
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--trigger", default="3 seconds")
    ap.add_argument("--no-simulator", action="store_true")
    ap.add_argument("--timeout", type=int, default=0, help="arrêt après N secondes (mode --no-simulator)")
    a = ap.parse_args()

    require(os.path.join(MODEL_DIR, "pred_B"), "02_prediction.py")
    require(os.path.join(MODEL_DIR, "congestion_clf"), "03_congestion.py")
    # Demo mode: every run replays from scratch (no restart/recovery yet, audit item R1 -> Phase 6)
    for d in (OUT, CKPT):
        shutil.rmtree(d, ignore_errors=True)
    os.makedirs(STREAM_INPUT_DIR, exist_ok=True)

    spark = get_spark("05-Streaming", shuffle_partitions=4)
    model_A = PipelineModel.load(os.path.join(MODEL_DIR, "pred_A"))
    model_B = PipelineModel.load(os.path.join(MODEL_DIR, "pred_B"))
    clf = PipelineModel.load(os.path.join(MODEL_DIR, "congestion_clf"))
    cfg = load_json("congestion_config.json")
    th, zth = cfg["thresholds"], cfg["z_threshold"]
    profile = spark.read.parquet(PROFILE_PARQUET).cache()

    # État applicatif : historique des 7 derniers jours (initialisé avec les
    # données nettoyées précédant le début du flux)
    hist_cols = CLEAN_COLUMNS
    window_h = F.expr(f"INTERVAL {HISTORY_HOURS} HOURS")
    state = {"history": (spark.read.parquet(FEATURES_PARQUET).select(*hist_cols)
                         .filter((F.col("ts") < a.start) &
                                 (F.col("ts") >= F.lit(a.start).cast("timestamp") - window_h))
                         .localCheckpoint()),
             "batches": []}

    stream = with_event_time(spark.readStream.schema(RAW_SCHEMA).option("header", True)
                             .option("maxFilesPerTrigger", 1).csv(STREAM_INPUT_DIR))

    # ---------------- Q1 : surveillance par micro-lot ----------------
    def process(batch_df, batch_id):
        t0 = time.time()
        if batch_df.isEmpty():
            return
        new = clean(batch_df).select(*hist_cols).localCheckpoint()
        hist = state["history"]
        combined = hist.unionByName(new)
        feat = build_features(combined)
        cur = feat.join(new.select("ts"), "ts", "inner")
        res = (score_observations(cur, model_A, model_B, clf, th, profile, zth)
               .withColumn("batch_id", F.lit(batch_id)))
        res = res.select("batch_id", *[c for c in res.columns if c != "batch_id"])
        res = res.localCheckpoint()
        res.write.mode("append").parquet(os.path.join(OUT, "surveillance"))

        s = res.agg(F.count("*").alias("n"), F.avg("abs_err").alias("mae"),
                    F.avg((F.col("level") == F.col("pred_level")).cast("int")).alias("acc"),
                    F.sum(F.col("alerte").isNotNull().cast("int")).alias("alertes"),
                    F.min("ts").alias("debut")).first()
        state["batches"].append({"batch": batch_id, "debut": str(s["debut"]), "n": s["n"],
                                 "mae": s["mae"], "acc_niveau": s["acc"], "alertes": s["alertes"],
                                 "latence_s": round(time.time() - t0, 2)})
        print(f"[lot {batch_id:>3}] {s['debut']} : {s['n']} relevés | MAE {s['mae']:.0f} | "
              f"niveaux corrects {s['acc']:.0%} | alertes {s['alertes']} | {time.time() - t0:.1f}s")
        for r in res.filter(F.col("alerte").isNotNull() & (F.col("alerte") != ALERT_HIGH_LEVEL)).collect():
            print(f"    ⚠ {r['alerte']} {r['ts']} : {r['traffic_volume']} véh/h (z={r['z']})")

        # state update: keep only the last HISTORY_HOURS (170) hours
        h = hist.unionByName(new)
        mx = h.agg(F.max("ts")).first()[0]
        state["history"] = h.filter(F.col("ts") > F.lit(mx) - window_h).localCheckpoint()

    q1 = (stream.writeStream.foreachBatch(process).trigger(processingTime=a.trigger)
          .option("checkpointLocation", os.path.join(CKPT, "surveillance")).queryName("surveillance").start())

    # ---------------- Q2 : fenêtres glissantes natives ----------------
    windows = window_aggregates(stream)
    q2 = (windows.writeStream.outputMode("append").format("parquet")
          .option("path", os.path.join(OUT, "fenetres"))
          .option("checkpointLocation", os.path.join(CKPT, "fenetres"))
          .trigger(processingTime=a.trigger).queryName("fenetres").start())

    # ---------------- Simulateur + attente ----------------
    if not a.no_simulator:
        th_sim = threading.Thread(target=sim.run, kwargs=dict(start=a.start, days=a.days, interval=a.interval),
                                  daemon=True)
        th_sim.start()
        th_sim.join()
        # attendre que tous les fichiers aient été traités
        n_files = len([f for f in os.listdir(STREAM_INPUT_DIR) if f.endswith(".csv")])
        while len(state["batches"]) < n_files:
            time.sleep(2)
        time.sleep(8)
    else:
        q1.awaitTermination(a.timeout or None)
    q1.stop(); q2.stop()

    # ---------------- Évaluation du traitement continu ----------------
    res = spark.read.parquet(os.path.join(OUT, "surveillance")).orderBy("ts").toPandas()
    win = spark.read.parquet(os.path.join(OUT, "fenetres")).orderBy("debut").toPandas()
    res["cum_mae"] = res["abs_err"].expanding().mean()
    n_batches = max(len(state["batches"]), 1)
    metrics = {
        "n_lots": len(state["batches"]), "n_releves": int(len(res)),
        "periode": [str(res.ts.min()), str(res.ts.max())],
        "mae_globale": round(float(res.abs_err.mean()), 2),
        "rmse_globale": round(float((res.abs_err ** 2).mean() ** 0.5), 2),
        "exactitude_niveaux": round(float((res.level == res.pred_level).mean()), 4),
        "part_modele_B": round(float((res.modele == "B").mean()), 4),
        "alertes": {str(k): int(v) for k, v in res.alerte.value_counts().items()},
        "latence_moyenne_lot_s": round(sum(b["latence_s"] for b in state["batches"]) / n_batches, 2),
        "n_fenetres_3h": int(len(win)),
        "lots": state["batches"],
    }
    save_json(metrics, "streaming_metrics.json")
    print({k: v for k, v in metrics.items() if k != "lots"})

    fig, axes = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
    ax = axes[0]
    ax.plot(res.ts, res.traffic_volume, color="#191919", linewidth=0.7, label="Réel")
    ax.plot(res.ts, res.pred_volume, color=SERIES[1], linewidth=0.7, label="Prévu (h+1)")
    if len(win):
        ax.plot(win.fin, win.volume_moyen_3h, color=SERIES[0], linewidth=1.2, label="Moyenne glissante 3 h (Q2)")
    al = res[res.alerte.isin([ALERT_DROP, "PIC_ANORMAL"])]
    ax.scatter(al.ts, al.traffic_volume, color=LEVEL_COLORS[3], s=16, zorder=3, label="Alerte anomalie")
    ax.set(ylabel="Véhicules / heure")
    ax.set_title("Flux simulé : volume réel, prévu et alertes", pad=28)
    ax.legend(ncol=4, loc="lower center", bbox_to_anchor=(0.5, 1.08), fontsize=8)
    ax = axes[1]
    ax.plot(res.ts, res.cum_mae, color=SERIES[1], label="MAE cumulée")
    ax.set(title="Qualité de la prévision au fil de l'arrivée des données", ylabel="MAE cumulée (véh/h)")
    fig.subplots_adjust(hspace=0.3)
    save(fig, "stream_suivi.png")

    fig, ax = plt.subplots(figsize=(11, 2.6))
    for i in range(4):
        sub = res[res.level == i]
        ax.scatter(sub.ts, [0] * len(sub), color=LEVEL_COLORS[i], s=14, marker="|", label=LEVEL_NAMES[i])
    ax.set_yticks([]); ax.grid(False)
    ax.set(title="Niveau de congestion observé dans le flux")
    ax.legend(ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.25))
    save(fig, "stream_niveaux.png")
    spark.stop()


if __name__ == "__main__":
    run_cli(main)
