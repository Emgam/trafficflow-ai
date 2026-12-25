"""File-based model lifecycle: candidate -> (policy check) -> production, with
archive and rollback. Phase 7 maps the same steps onto MLflow registry stages.

Layout (under models/):
    <name>/                  production model (path used by streaming / API)
    candidates/<name>/       last trained candidate, promoted or not
    archive/<name>/<stamp>/  previous production models (rollback targets)

Every directory holds a model_card.json (see model_card.py). Only the
production folders are tracked by git; candidates/ and archive/ are local.

CLI:  python -m trafficflow.model_store status
      python -m trafficflow.model_store rollback pred_B
"""
import argparse
import logging
import os
import shutil
from datetime import datetime, timezone
from typing import Dict, List

from .config import MODEL_DIR
from .errors import MissingArtifactError
from .model_card import read_card, write_card
from .promotion import DEFAULT_POLICY, PromotionPolicy, decide

log = logging.getLogger(__name__)


def production_dir(name: str, root: str = MODEL_DIR) -> str:
    return os.path.join(root, name)


def candidate_dir(name: str, root: str = MODEL_DIR) -> str:
    return os.path.join(root, "candidates", name)


def archive_root(name: str, root: str = MODEL_DIR) -> str:
    return os.path.join(root, "archive", name)


def _replace_dir(src: str, dst: str) -> None:
    tmp = dst + ".tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    shutil.copytree(src, tmp)
    shutil.rmtree(dst, ignore_errors=True)
    os.replace(tmp, dst)


def save_candidate(name: str, model, card: Dict, root: str = MODEL_DIR) -> str:
    """Save a Spark ML model (anything with .write()) + its card as the candidate `name`."""
    d = candidate_dir(name, root)
    model.write().overwrite().save(d)
    write_card(d, {**card, "status": "candidate"})
    return d


def promote_if_better(name: str, card: Dict, baselines_val: Dict[str, Dict[str, float]],
                      policy: PromotionPolicy = DEFAULT_POLICY, root: str = MODEL_DIR) -> Dict:
    """`card` is the candidate's model card (already saved in candidates/<name>) whose
    metrics["validation"] are compared with the validation baselines and with the
    validation metrics of the current production card. Returns the decision dict."""
    cand = candidate_dir(name, root)
    prod = production_dir(name, root)
    prod_card = read_card(prod)
    prod_val = (prod_card or {}).get("metrics", {}).get("validation")
    decision = decide(card["metrics"]["validation"], baselines_val, prod_val, policy).as_dict()
    if os.path.exists(prod) and prod_card is None:
        decision["reasons"] = [r for r in decision["reasons"] if r != "no production model: first promotion"]
        decision["reasons"].append("production model has no model card (pre-Phase-3 artifact): "
                                   "compared with baselines only")
    card = {**card, "promotion": decision, "policy": policy.__dict__}
    if decision["promote"]:
        if os.path.exists(prod):
            stamp = (prod_card or {}).get("created_at") or datetime.now(timezone.utc).isoformat(timespec="seconds")
            dst = os.path.join(archive_root(name, root), stamp.replace(":", "").replace("+", "_"))
            _replace_dir(prod, dst)
        card["status"] = "production"
        write_card(cand, card)
        _replace_dir(cand, prod)
        log.info("  [promotion] %s promu en production", name)
    else:
        card["status"] = "rejected"
        write_card(cand, card)
        log.info("  [promotion] %s NON promu : %s", name, "; ".join(r for r in decision["reasons"] if "FAIL" in r))
    return decision


def list_archive(name: str, root: str = MODEL_DIR) -> List[str]:
    ar = archive_root(name, root)
    return sorted(os.listdir(ar)) if os.path.isdir(ar) else []


def rollback(name: str, root: str = MODEL_DIR) -> str:
    """Restore the most recent archived model as production; the current
    production model is archived in turn. Returns the restored archive id."""
    versions = list_archive(name, root)
    if not versions:
        raise MissingArtifactError(f"aucune version archivée pour {name} : rollback impossible")
    latest = versions[-1]
    src = os.path.join(archive_root(name, root), latest)
    prod = production_dir(name, root)
    if os.path.exists(prod):
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%S") + "_rolled_back"
        _replace_dir(prod, os.path.join(archive_root(name, root), stamp))
    _replace_dir(src, prod)
    shutil.rmtree(src)
    card = read_card(prod) or {}
    card["status"] = "production"
    card["restored_by_rollback"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    write_card(prod, card)
    return latest


def status(root: str = MODEL_DIR) -> Dict[str, Dict]:
    out = {}
    for name in sorted(os.listdir(root)) if os.path.isdir(root) else []:
        path = os.path.join(root, name)
        if name in ("candidates", "archive") or not os.path.isdir(path):
            continue
        card = read_card(path) or {}
        out[name] = {"status": card.get("status", "unknown (no model card)"),
                     "created_at": card.get("created_at"),
                     "validation": card.get("metrics", {}).get("validation"),
                     "archived_versions": len(list_archive(name, root))}
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="python -m trafficflow.model_store")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    rb = sub.add_parser("rollback")
    rb.add_argument("name")
    a = ap.parse_args(argv)
    if a.cmd == "status":
        for name, info in status().items():
            print(f"{name:20s} {info['status']:12s} created={info['created_at']} "
                  f"val={info['validation']} archived={info['archived_versions']}")
    else:
        print(f"{a.name}: restored {rollback(a.name)}")


if __name__ == "__main__":
    from .cli import run_cli
    run_cli(main)
