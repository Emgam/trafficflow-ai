"""
Simulateur de capteurs : REJOUE la période de test (données historiques UCI
2017-2018) sous forme de flux. Ce ne sont pas des données de capteurs en direct.

Chaque fichier CSV écrit dans stream/input/ contient les observations brutes
d'une tranche de temps (par défaut 1 jour = 24 relevés horaires), déposé toutes
les --interval secondes. Logique : trafficflow.simulator.

Usage autonome :
    python src/04_stream_simulator.py --start 2017-10-01 --days 60 --interval 2
"""
import argparse

from trafficflow.cli import run_cli
from trafficflow.simulator import run


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2017-10-01")
    ap.add_argument("--days", type=int, default=60, help="0 = toute la période restante")
    ap.add_argument("--interval", type=float, default=2.0, help="secondes entre deux fichiers")
    ap.add_argument("--hours-per-file", type=int, default=24)
    a = ap.parse_args()
    run(a.start, a.days, a.interval, a.hours_per_file)


if __name__ == "__main__":
    run_cli(main)
