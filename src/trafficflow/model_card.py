"""Reproducibility metadata saved next to every trained model (model_card.json):
dataset fingerprint, code version, library versions, features, parameters,
metrics and timestamp. Pure Python (Spark version is passed in)."""
import hashlib
import json
import os
import platform
import subprocess
from datetime import datetime, timezone
from typing import Any, Dict, List

from . import __version__
from .config import ROOT

CARD_NAME = "model_card.json"


def file_sha256(path: str, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def git_revision(root: str = ROOT) -> str | None:
    """Commit hash, suffixed with '-dirty' when tracked files have local changes; None outside git.
    TRAFFICFLOW_GIT_REV overrides it (containers without git / with a mounted repo)."""
    if os.environ.get("TRAFFICFLOW_GIT_REV"):
        return os.environ["TRAFFICFLOW_GIT_REV"]
    try:
        rev = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
                             text=True, timeout=10, check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=root,
                               capture_output=True, text=True, timeout=10, check=True).stdout.strip()
        return rev + ("-dirty" if dirty else "")
    except (OSError, subprocess.SubprocessError):
        return None


def build_card(name: str, task: str, features: List[str], params: Dict[str, Any],
               metrics: Dict[str, Any], dataset_path: str, split: Dict[str, Any],
               spark_version: str | None = None, notes: List[str] | None = None) -> Dict[str, Any]:
    return {
        "name": name,
        "task": task,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "code": {"trafficflow": __version__, "git": git_revision()},
        "runtime": {"python": platform.python_version(), "spark": spark_version},
        "dataset": {"path": os.path.relpath(dataset_path, ROOT),
                    "sha256": file_sha256(dataset_path) if os.path.exists(dataset_path) else None},
        "split": split,
        "features": features,
        "params": params,
        "metrics": metrics,
        "notes": notes or [],
    }


def write_card(model_dir: str, card: Dict[str, Any]) -> str:
    os.makedirs(model_dir, exist_ok=True)
    path = os.path.join(model_dir, CARD_NAME)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(card, f, indent=2, ensure_ascii=False, default=str)
    return path


def read_card(model_dir: str) -> Dict[str, Any] | None:
    path = os.path.join(model_dir, CARD_NAME)
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)
