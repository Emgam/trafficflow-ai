"""Promotion policy and model cards (pure Python)."""
import json
import os

import pytest

from trafficflow.model_card import build_card, file_sha256, read_card, write_card
from trafficflow.promotion import PromotionPolicy, decide

BASELINES = {"profile": {"rmse": 435.0}, "persistence_h1": {"rmse": 817.0}}


def test_first_promotion_requires_beating_best_baseline_by_margin():
    assert decide({"rmse": 400.0, "r2": 0.95}, BASELINES).promote          # 8 % better
    d = decide({"rmse": 420.0, "r2": 0.95}, BASELINES)                      # 3.4 % better < 5 %
    assert not d.promote
    assert any("FAIL" in r and "profile" in r for r in d.reasons)


def test_no_regression_against_production():
    assert decide({"rmse": 230.0, "r2": 0.98}, BASELINES, production={"rmse": 235.0}).promote
    d = decide({"rmse": 240.0, "r2": 0.98}, BASELINES, production={"rmse": 235.0})
    assert not d.promote and any("production" in r and "FAIL" in r for r in d.reasons)


def test_tolerance_and_r2_floor():
    lenient = PromotionPolicy(max_regression_vs_prod=0.05)
    assert decide({"rmse": 240.0}, BASELINES, {"rmse": 235.0}, lenient).promote
    assert not decide({"rmse": 300.0, "r2": -0.2}, BASELINES).promote


def test_missing_baselines_or_metric():
    assert not decide({"rmse": 1.0}, {}).promote
    with pytest.raises(KeyError):
        decide({"mae": 1.0}, BASELINES)


def test_model_card_roundtrip(tmp_path):
    data = tmp_path / "data.csv"
    data.write_text("a,b\n1,2\n")
    card = build_card("pred_h1", "regression", ["hour"], {"maxDepth": 12}, {"test": {"rmse": 1.0}},
                      str(data), {"train_end": "2017-10-01"}, spark_version="4.0.1")
    assert card["dataset"]["sha256"] == file_sha256(str(data))
    assert card["created_at"].endswith("+00:00")
    path = write_card(str(tmp_path / "model"), card)
    assert json.loads(open(path, encoding="utf-8").read())["params"] == {"maxDepth": 12}
    assert read_card(str(tmp_path / "model"))["name"] == "pred_h1"
    assert read_card(str(tmp_path / "missing")) is None


def _candidate(root, name, val_rmse, marker):
    from trafficflow.model_store import candidate_dir

    d = candidate_dir(name, str(root))
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "weights.txt"), "w") as f:
        f.write(marker)
    card = {"name": name, "created_at": f"2026-01-0{marker}T00:00:00+00:00",
            "metrics": {"validation": {"rmse": val_rmse, "r2": 0.98}}}
    write_card(d, card)
    return card


def _weights(path):
    with open(os.path.join(path, "weights.txt")) as f:
        return f.read()


def test_promote_archive_and_rollback(tmp_path):
    from trafficflow.model_store import list_archive, production_dir, promote_if_better, rollback, status

    prod = production_dir("pred_B", str(tmp_path))
    assert promote_if_better("pred_B", _candidate(tmp_path, "pred_B", 240.0, "1"), BASELINES,
                             root=str(tmp_path))["promote"]
    assert _weights(prod) == "1" and read_card(prod)["status"] == "production"

    # worse than production -> rejected, production untouched
    d = promote_if_better("pred_B", _candidate(tmp_path, "pred_B", 250.0, "2"), BASELINES, root=str(tmp_path))
    assert not d["promote"] and _weights(prod) == "1"

    # better -> promoted, previous version archived
    assert promote_if_better("pred_B", _candidate(tmp_path, "pred_B", 230.0, "3"), BASELINES,
                             root=str(tmp_path))["promote"]
    assert _weights(prod) == "3" and len(list_archive("pred_B", str(tmp_path))) == 1

    rollback("pred_B", str(tmp_path))
    assert _weights(prod) == "1"
    assert read_card(prod)["status"] == "production"
    assert status(str(tmp_path))["pred_B"]["archived_versions"] == 1   # the rolled-back v3


def test_rollback_without_archive_fails(tmp_path):
    from trafficflow.errors import MissingArtifactError
    from trafficflow.model_store import rollback

    with pytest.raises(MissingArtifactError):
        rollback("pred_A", str(tmp_path))


def test_legacy_production_without_card_is_archived_with_honest_reason(tmp_path):
    from trafficflow.model_store import list_archive, production_dir, promote_if_better

    prod = production_dir("pred_A", str(tmp_path))
    os.makedirs(prod)
    with open(os.path.join(prod, "weights.txt"), "w") as f:
        f.write("legacy")
    d = promote_if_better("pred_A", _candidate(tmp_path, "pred_A", 240.0, "new"), BASELINES, root=str(tmp_path))
    assert d["promote"] and _weights(prod) == "new"
    assert not any("first promotion" in r for r in d["reasons"])
    assert any("no model card" in r for r in d["reasons"])
    assert len(list_archive("pred_A", str(tmp_path))) == 1
