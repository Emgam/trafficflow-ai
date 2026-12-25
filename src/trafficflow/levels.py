"""Traffic-intensity level of a volume, in pure Python (no Spark), for APIs and services.

Levels are volume quantiles of the training period: they express relative
traffic intensity, not verified road congestion (see trafficflow.congestion)."""
from bisect import bisect_right
from typing import Sequence

from .config import LEVEL_NAMES


def level_of(volume: float, thresholds: Sequence[float]) -> int:
    """0..3, same boundaries as congestion.level_expr: v < t0 -> 0, t0 <= v < t1 -> 1, ..."""
    if len(thresholds) != 3 or list(thresholds) != sorted(thresholds):
        raise ValueError(f"3 ascending thresholds expected, got {thresholds}")
    return bisect_right(list(thresholds), volume)


def level_name(volume: float, thresholds: Sequence[float]) -> str:
    return LEVEL_NAMES[level_of(volume, thresholds)]
