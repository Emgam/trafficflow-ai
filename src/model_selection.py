"""
Sélection de modèle sans fuite d'information (pur Python, testable sans Spark).

Règle : le choix du meilleur modèle (hyperparamètres ET famille d'algorithme)
se fait uniquement sur la période de validation. L'année de test n'est
évaluée qu'une fois, après le choix, pour rapporter une performance non biaisée.
"""
from typing import Any, Dict, Iterable, Tuple


def best_per_family(results: Iterable[Tuple[str, Dict[str, Any], Dict[str, float], Any]],
                    metric: str = "rmse") -> Dict[str, Tuple[Dict[str, Any], Dict[str, float], Any]]:
    """results : itérable de (famille, params, métriques_validation, extra).
    Renvoie {famille: (params, métriques_validation, extra)} avec, pour chaque
    famille, le réglage qui minimise `metric` en validation."""
    best: Dict[str, Tuple[Dict[str, Any], Dict[str, float], Any]] = {}
    for family, params, val_metrics, extra in results:
        if metric not in val_metrics:
            raise KeyError(f"métrique '{metric}' absente des résultats de validation de {family}")
        if family not in best or val_metrics[metric] < best[family][1][metric]:
            best[family] = (params, val_metrics, extra)
    return best


def select_overall(best: Dict[str, Tuple[Dict[str, Any], Dict[str, float], Any]],
                   metric: str = "rmse") -> str:
    """Famille retenue = meilleure métrique de VALIDATION (jamais de test)."""
    if not best:
        raise ValueError("aucun candidat à comparer")
    return min(best, key=lambda fam: best[fam][1][metric])
