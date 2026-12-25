"""Historical replay source: writes the test period to stream/input/ as CSV files.

This is a REPLAY of the 2017-2018 UCI data, not live sensor data. Each CSV file
holds the raw rows (same format as the UCI dataset) of one time slice (default
1 day = 24 hourly records); one file is dropped every `interval` seconds and
Spark Structured Streaming watches the folder (file source).

Writes are atomic (hidden .tmp file then rename), so Spark never reads a
partial file.
"""
import logging
import os
import shutil
import time

import pandas as pd

from .config import RAW_CSV, STREAM_INPUT_DIR
from .errors import DataNotFoundError

log = logging.getLogger(__name__)


def load_replay(start: str, days: int, path: str = RAW_CSV) -> pd.DataFrame:
    if not os.path.exists(path):
        raise DataNotFoundError(f"Fichier de données introuvable : {path}")
    raw = pd.read_csv(path)
    raw["_ts"] = pd.to_datetime(raw["date_time"])
    t0 = pd.Timestamp(start)
    t1 = t0 + pd.Timedelta(days=days) if days else raw["_ts"].max() + pd.Timedelta(hours=1)
    return raw[(raw["_ts"] >= t0) & (raw["_ts"] < t1)].sort_values("_ts")


def run(start: str = "2017-10-01", days: int = 60, interval: float = 2.0, hours_per_file: int = 24,
        reset: bool = True, input_dir: str = STREAM_INPUT_DIR, log_fn=None) -> int:
    """Replay [start, start+days) into `input_dir`. Returns the number of files written.

    hours_per_file should divide 24: the streaming cleaner propagates holidays
    within a micro-batch only (docs/PROJECT_AUDIT.md, R4)."""
    say = log_fn or log.info
    if 24 % hours_per_file:
        log.warning("hours_per_file=%d ne divise pas 24 : la propagation des jours fériés "
                    "par micro-lot sera incomplète", hours_per_file)
    if reset and os.path.exists(input_dir):
        shutil.rmtree(input_dir)
    os.makedirs(input_dir, exist_ok=True)
    data = load_replay(start, days)
    data["_slot"] = ((data["_ts"] - data["_ts"].min()).dt.total_seconds()
                     // (3600 * hours_per_file)).astype(int)
    n = 0
    for _, chunk in data.groupby("_slot"):
        name = f"traffic_{chunk['_ts'].min():%Y%m%d_%H%M}.csv"
        tmp = os.path.join(input_dir, "." + name + ".tmp")
        chunk.drop(columns=["_ts", "_slot"]).to_csv(tmp, index=False)
        os.replace(tmp, os.path.join(input_dir, name))
        n += 1
        if n % 10 == 0:
            say(f"[simulateur] {n} fichiers émis (dernier : {name}, {len(chunk)} relevés)")
        time.sleep(interval)
    say(f"[simulateur] terminé : {n} fichiers, {len(data)} relevés")
    return n
