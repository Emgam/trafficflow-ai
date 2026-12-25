"""Read-only access to pipeline artifacts on disk (metrics JSON, model cards).
Small files, cached and re-read only when they change on disk."""
import json
import os
from typing import Any

from app.core.config import get_settings

_cache: dict[str, tuple[float, Any]] = {}

LEVEL_NAMES = ["Fluide", "Modéré", "Dense", "Congestionné"]


def _read_json(path: str) -> Any | None:
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        return None
    hit = _cache.get(path)
    if hit and hit[0] == mtime:
        return hit[1]
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    _cache[path] = (mtime, data)
    return data


def metrics(name: str) -> Any | None:
    return _read_json(os.path.join(get_settings().metrics_dir, name))


def congestion_config() -> dict | None:
    """{"thresholds": [P50, P75, P90], "level_names": [...], "z_threshold": 2.5} from 03_congestion.py."""
    return metrics("congestion_config.json")


def model_card(name: str) -> dict | None:
    return _read_json(os.path.join(get_settings().models_dir, name, "model_card.json"))


def model_dir(name: str) -> str:
    return os.path.join(get_settings().models_dir, name)


def level_of(volume: float, thresholds: list[float]) -> int:
    """Same boundaries as trafficflow.levels.level_of (kept dependency-free for the API image)."""
    return sum(volume >= t for t in thresholds)


def halfwidth_for_hour(card: dict, hour: int) -> float | None:
    iv = (card.get("metrics") or {}).get("intervalles") or {}
    per = iv.get("par_hour") or {}
    hw = per.get(str(hour), per.get(hour))   # JSON turns int keys into strings
    return float(hw) if hw is not None else (float(iv["global"]) if "global" in iv else None)
