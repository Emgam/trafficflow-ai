"""Project paths and constants. Pure Python, no side effects at import time."""
import os

ROOT = os.environ.get(
    "TRAFFICFLOW_ROOT",
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
DATA_DIR = os.path.join(ROOT, "data")
OUT_DIR = os.path.join(ROOT, "outputs")
FIG_DIR = os.path.join(OUT_DIR, "figures")
MET_DIR = os.path.join(OUT_DIR, "metrics")
MODEL_DIR = os.path.join(ROOT, "models")
STREAM_DIR = os.path.join(ROOT, "stream")
STREAM_INPUT_DIR = os.path.join(STREAM_DIR, "input")
STREAM_OUTPUT_DIR = os.path.join(STREAM_DIR, "output")
STREAM_CHECKPOINT_DIR = os.path.join(STREAM_DIR, "checkpoints")

RAW_CSV = os.environ.get("TRAFFIC_CSV", os.path.join(DATA_DIR, "Metro_Interstate_Traffic_Volume.csv"))
CLEAN_PARQUET = os.path.join(DATA_DIR, "traffic_clean.parquet")
FEATURES_PARQUET = os.path.join(DATA_DIR, "traffic_features.parquet")
TEST_PREDICTIONS_PARQUET = os.path.join(DATA_DIR, "test_predictions.parquet")
PROFILE_PARQUET = os.path.join(DATA_DIR, "profil_habituel.parquet")

# Chronological split (no information flows from the future to the past)
TRAIN_END = "2017-10-01 00:00:00"    # train: Oct 2012 -> Sep 2017
VALID_START = "2017-04-01 00:00:00"  # validation (tuning): last 6 months of train
# test: Oct 2017 -> Sep 2018 (last year, also replayed by the stream simulator)

WEATHER_CATEGORIES = ["Clouds", "Clear", "Mist", "Rain", "Snow", "Drizzle",
                      "Haze", "Thunderstorm", "Fog", "Smoke", "Squall"]

# Relative traffic-intensity levels derived from volume quantiles (see congestion.py:
# they describe how busy an hour is compared with history, not verified road congestion).
LEVEL_NAMES = ["Fluide", "Modéré", "Dense", "Congestionné"]
LEVEL_QUANTILES = [0.5, 0.75, 0.9]
Z_THRESHOLD = 2.5

LABEL = "traffic_volume"


def ensure_dirs() -> None:
    """Create the output folders. Called by the CLI entry points, never at import."""
    for d in (DATA_DIR, OUT_DIR, FIG_DIR, MET_DIR, MODEL_DIR):
        os.makedirs(d, exist_ok=True)
