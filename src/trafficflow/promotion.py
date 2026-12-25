"""Model promotion policy (pure Python): a newly trained model is NOT promoted
automatically. It must beat the naive baselines and must not regress against
the model currently in production. Phase 7 applies the same policy to MLflow
registry stages.

All comparisons use VALIDATION or backtest metrics supplied by the caller; the
test year is reserved for reporting.
"""
from dataclasses import dataclass, field
from typing import Dict, List


@dataclass(frozen=True)
class PromotionPolicy:
    metric: str = "rmse"                  # lower is better
    min_gain_vs_baseline: float = 0.05    # >= 5 % better than the best naive baseline
    max_regression_vs_prod: float = 0.0   # must not be worse than production
    min_r2: float | None = 0.0         # sanity floor (None = no check)


DEFAULT_POLICY = PromotionPolicy()


@dataclass
class PromotionDecision:
    promote: bool
    reasons: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict:
        return {"promote": self.promote, "reasons": self.reasons}


def decide(candidate: Dict[str, float], baselines: Dict[str, Dict[str, float]],
           production: Dict[str, float] | None = None,
           policy: PromotionPolicy | None = None) -> PromotionDecision:
    """candidate / production: metric dicts ({"rmse": ..., "r2": ...});
    baselines: {name: metric dict}. Returns the decision with every reason."""
    policy = policy or DEFAULT_POLICY
    m = policy.metric
    if m not in candidate:
        raise KeyError(f"candidate has no '{m}' metric")
    reasons, ok = [], True

    usable = {k: v[m] for k, v in baselines.items() if v.get(m) is not None}
    if not usable:
        ok = False
        reasons.append("no baseline to compare against")
    else:
        best_name = min(usable, key=usable.get)
        best = usable[best_name]
        gain = (best - candidate[m]) / best if best else 0.0
        passed = gain >= policy.min_gain_vs_baseline
        ok &= passed
        reasons.append(f"{'OK' if passed else 'FAIL'}: {m} {candidate[m]:.2f} vs best baseline "
                       f"'{best_name}' {best:.2f} (gain {gain:+.1%}, required {policy.min_gain_vs_baseline:.0%})")

    if policy.min_r2 is not None and "r2" in candidate:
        passed = candidate["r2"] >= policy.min_r2
        ok &= passed
        reasons.append(f"{'OK' if passed else 'FAIL'}: r2 {candidate['r2']:.3f} (floor {policy.min_r2})")

    if production is None:
        reasons.append("no production model: first promotion")
    else:
        if m not in production:
            raise KeyError(f"production model has no '{m}' metric")
        limit = production[m] * (1 + policy.max_regression_vs_prod)
        passed = candidate[m] <= limit
        ok &= passed
        reasons.append(f"{'OK' if passed else 'FAIL'}: {m} {candidate[m]:.2f} vs production "
                       f"{production[m]:.2f} (max allowed {limit:.2f})")
    return PromotionDecision(ok, reasons)
