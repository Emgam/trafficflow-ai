"""Shared matplotlib style: thin marks, discreet axes, fixed-order
colour-blind-validated categorical palette. Headless backend (Agg)."""
import logging
import os

import matplotlib

matplotlib.use("Agg")  # must run before pyplot is imported
import matplotlib.pyplot as plt  # noqa: E402

from .config import FIG_DIR  # noqa: E402

log = logging.getLogger(__name__)

SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
SEQ = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
# Levels are states -> status palette (always shown with a label)
LEVEL_COLORS = ["#0aac23", "#fbb315", "#f18a59", "#dc3c3d"]
INK, INK2, GRID = "#191919", "#666666", "#e7e7e7"

plt.rcParams.update({
    "figure.dpi": 110, "savefig.dpi": 150, "savefig.bbox": "tight",
    "font.size": 10, "axes.titlesize": 12, "axes.titleweight": "bold",
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.prop_cycle": matplotlib.cycler(color=SERIES),
    "lines.linewidth": 2, "legend.frameon": False, "text.color": INK,
})

__all__ = ["plt", "save", "SERIES", "SEQ", "LEVEL_COLORS", "INK", "INK2", "GRID"]


def save(fig, name: str, directory: str = FIG_DIR) -> str:
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, name)
    fig.savefig(path)
    plt.close(fig)
    log.info("  figure -> %s", path)
    return path
