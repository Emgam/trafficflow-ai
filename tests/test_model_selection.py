"""Model selection must use validation metrics only (regression test for the
test-set selection leak found in the audit, docs/PROJECT_AUDIT.md §3.1)."""
import pytest

from trafficflow.model_selection import best_per_family, select_overall


def test_best_setting_per_family_uses_validation_rmse():
    runs = [
        ("RandomForest", {"maxDepth": 8}, {"rmse": 356.8}, False),
        ("RandomForest", {"maxDepth": 12}, {"rmse": 326.2}, False),
        ("GBT", {"maxDepth": 5}, {"rmse": 331.4}, False),
        ("GBT", {"maxDepth": 8}, {"rmse": 361.7}, False),
    ]
    best = best_per_family(runs)
    assert best["RandomForest"][0] == {"maxDepth": 12}
    assert best["GBT"][0] == {"maxDepth": 5}


def test_overall_choice_ignores_test_scores():
    # Validation figures from outputs/metrics/prediction_metrics.json, scenario A:
    # RF wins on validation (326 vs 331) even though GBT was better on test (399 vs 404).
    best = {"RandomForest": ({}, {"rmse": 326.17}, False), "GBT": ({}, {"rmse": 331.44}, False)}
    assert select_overall(best) == "RandomForest"


def test_missing_metric_is_an_error():
    with pytest.raises(KeyError):
        best_per_family([("LR", {}, {"mae": 1.0}, None)])


def test_empty_candidates_is_an_error():
    with pytest.raises(ValueError):
        select_overall({})
