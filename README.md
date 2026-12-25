# Prédiction du trafic urbain et détection de la congestion (PySpark)

Projet Big Data : jeu de données UCI « Metro Interstate Traffic Volume » (ID 492),
48 204 relevés horaires sur l'autoroute I-94 (Minneapolis–Saint Paul), oct. 2012 à sept. 2018.

## État du projet (refonte en cours)

Le dépôt est en cours de transformation en plateforme d'analyse du trafic (API, tableau de bord, Kafka, MLOps).
L'audit initial et le plan par phases sont dans [`docs/PROJECT_AUDIT.md`](docs/PROJECT_AUDIT.md).

Phase 1 (stabilisation) :
- le modèle retenu dans chaque scénario est désormais choisi sur la **validation**, plus sur le test ;
- les fenêtres glissantes du streaming dédupliquent les heures répétées (une ligne par condition météo) ;
- `.gitignore`, `pyproject.toml` (pytest + ruff), `requirements-dev.txt`, tests dans `tests/`.

Les fichiers `outputs/metrics/*.json` et `models/` ont été régénérés avec ces corrections (Docker, Java 17, PySpark 4.0.1) ;
toutes les métriques d'origine sont reproduites à l'identique, sauf le modèle du scénario A (Random Forest au lieu de GBT).

Phase 2 (refactorisation) : la logique des scripts `src/0X_*.py` est passée dans le package
`src/trafficflow/` ; les scripts sont devenus de simples points d'entrée (mêmes fichiers produits, mêmes
clés JSON). Le package ne fait rien à l'import et lève des exceptions au lieu d'appeler `sys.exit`.

```bash
pip install -r requirements-dev.txt
pytest            # les tests Spark sont ignorés si Java/pyspark sont absents
ruff check src tests
```

Phase 3 (évaluation et gestion des modèles) : base naïve h-24, F1 macro, analyse des résidus,
modèles directs par horizon (`06_forecast_horizons.py`), intervalles de prévision conformes,
fiche `model_card.json` à côté de chaque modèle et **porte de promotion** : un modèle entraîné est
d'abord enregistré comme candidat (`models/candidates/`) et ne remplace le modèle de production que
s'il bat les bases naïves d'au moins 5 % et ne régresse pas par rapport à la production (métriques
de validation). L'ancien modèle est archivé (`models/archive/`) :

```bash
python -m trafficflow.model_store status
python -m trafficflow.model_store rollback pred_B
```

Sans Java local, tout passe par Docker :

```bash
docker build -f docker/spark-dev.Dockerfile -t trafficflow-spark-dev .
docker run --rm -v "$PWD:/app" trafficflow-spark-dev pytest -q
docker run --rm -v "$PWD:/app" trafficflow-spark-dev python src/01_eda_preparation.py
```

Phase 4 (API et base de données) : API FastAPI (`backend/`) au-dessus de PostgreSQL. Spark reste hors du
chemin des requêtes : le pipeline écrit Parquet/JSON, `07_batch_scoring.py` applique les modèles de
production à l'année de test, et un chargeur idempotent (pandas, sans Spark) publie le tout en base.
Chaque réponse a la forme `{data, meta}` et chaque ligne porte sa provenance (`historical`,
`test_backtest`, `stream_replay`, `kafka`, `online`). Les choix sont expliqués dans
[`docs/DECISIONS.md`](docs/DECISIONS.md).

```bash
cp .env.example .env                       # puis choisir un mot de passe
docker run -d --name trafficflow-postgres-dev --env-file .env -p 127.0.0.1:5433:5432 \
  -v trafficflow_pgdata_dev:/var/lib/postgresql/data postgres:16-alpine
cd backend
pip install -r requirements-dev.txt
set -a && . ../.env && set +a              # PowerShell : définir DATABASE_URL à la main
alembic upgrade head                       # schéma
python -m app.etl.load_outputs             # données + résultats + fiches modèles (rejouable)
uvicorn app.main:app --port 8000           # documentation interactive : http://127.0.0.1:8000/docs
pytest                                     # + TEST_POSTGRES_URL=<base jetable> pour les tests PostgreSQL
```

`POST /api/v1/predictions/predict` a besoin de Java 17/21 et de pyspark dans l'environnement de l'API
(première requête ≈ 1 min, le temps de démarrer Spark ; ensuite quelques secondes). Sans Java, ce seul
point d'accès répond 503 ; mettre `ENABLE_MODEL_SERVING=false` pour ne pas essayer.

Phase 5 (tableau de bord) : application React/TypeScript dans `frontend/` (Vite, Tailwind, Recharts,
React Query), thème sombre, 8 pages : vue d'ensemble, suivi en direct, prévision, intensité et anomalies,
analyses historiques, assistant IA, suivi des modèles, santé du système. Le tableau de bord n'affiche que
des données servies par l'API. Les niveaux de volume y sont présentés comme une intensité relative et
non comme une congestion mesurée. Les fonctions non disponibles (prévision en ligne sans Spark, dérive,
assistant) affichent un état explicite plutôt que des valeurs fictives.

```bash
cd frontend
npm install
npm run dev            # http://localhost:5173, l'API (port 8000) est relayée par Vite
npm test               # vitest
npm run build          # vérification des types + build de production dans dist/
```

`VITE_API_PROXY=http://127.0.0.1:8001 npm run dev` pointe le tableau de bord vers une autre instance de l'API.

## Contenu

| Fichier | Rôle |
|---|---|
| `src/trafficflow/` | Package réutilisable (importé par les scripts, les tests et la future API) : `config`, `io`, `spark`, `cleaning`, `features`, `modeling`, `model_selection`, `congestion`, `levels`, `streaming`, `simulator`, `viz`, `cli` |
| `src/common.py` | Compatibilité : ré-exporte l'ancien module depuis `trafficflow` |
| `tests/` | Tests unitaires (pytest) ; les tests Spark nécessitent Java 17/21 |
| `docker/spark-dev.Dockerfile` | Image Python 3.12 + Java 17 + PySpark pour tests et exécution |
| `src/01_eda_preparation.py` | Analyse exploratoire, qualité des données, nettoyage -> `data/*.parquet`, figures `eda_*` |
| `src/02_prediction.py` | Régression Spark ML (linéaire, Random Forest, GBT), 2 scénarios, bases naïves -> `models/pred_A`, `models/pred_B` |
| `src/03_congestion.py` | Niveaux de congestion (quantiles + KMeans), classifieur RF, détection d'anomalies (z-score) |
| `src/06_forecast_horizons.py` | Prévision directe à h = 1, 3, 6, 24 h (information disponible à t-h uniquement), bases naïves par horizon, intervalles à 90 %, promotion -> `models/forecast_h*` |
| `src/07_batch_scoring.py` | Applique les modèles **de production** à l'année de test -> `data/results/` (prévisions par horizon avec intervalles, niveaux d'intensité, anomalies), chargés ensuite en base par l'API |
| `src/04_stream_simulator.py` | Simulateur de capteurs : rejoue l'année de test fichier par fichier |
| `src/05_streaming.py` | Spark Structured Streaming : surveillance en continu (foreachBatch) + fenêtres glissantes avec watermark |
| `run_all.sh` / `run_all.ps1` | Exécutent toutes les étapes dans l'ordre (Linux-macOS / Windows) |
| `setup_windows.ps1` | Windows : télécharge winutils.exe et hadoop.dll |
| `outputs/metrics/*.json` | Tous les résultats chiffrés |
| `outputs/figures/*.png` | Toutes les figures du rapport |
| `rapport/` | Rapport détaillé |

## Prérequis

- Java 17 ou 21 (requis par Spark 4), avec `JAVA_HOME` défini
- Python 3.10 à 3.12 recommandé (PySpark 4.0.1 n'est pas officiellement testé avec Python 3.13/3.14)
- Windows : voir la section « Windows » ci-dessous (winutils obligatoire)

```bash
python -m venv venv
source venv/bin/activate          # Windows : venv\Scripts\activate
pip install -r requirements.txt
```

## Windows (PowerShell)

`run_all.sh` est un script Bash : sous PowerShell il ne fait rien. Utiliser `run_all.ps1`.

Sous Windows, Spark a besoin de **winutils.exe** et **hadoop.dll** pour écrire des fichiers
(Parquet, checkpoints). Sans eux, l'étape 1 échoue avec
`HADOOP_HOME and hadoop.home.dir are unset` et toutes les étapes suivantes échouent en cascade.

```powershell
cd C:\chemin\vers\projet_trafic
py -3.12 -m venv venv                 # ou : python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
powershell -ExecutionPolicy Bypass -File setup_windows.ps1   # télécharge winutils.exe + hadoop.dll dans hadoop\bin
# copier Metro_Interstate_Traffic_Volume.csv dans data\
powershell -ExecutionPolicy Bypass -File run_all.ps1          # ou : .\run_all.ps1 -Days 10
```

`setup_windows.ps1` place les deux fichiers dans `hadoop\bin` du projet ; le code Python
définit alors `HADOOP_HOME` et le `PATH` tout seul. Si vous avez déjà un `HADOOP_HOME`
valide (contenant `bin\winutils.exe`), il est utilisé en priorité.
Installation manuelle possible : télécharger `winutils.exe` et `hadoop.dll` depuis
https://github.com/kontext-tech/winutils/tree/master/hadoop-3.4.0-win10-x64/bin
dans `C:\hadoop\bin`, puis `setx HADOOP_HOME C:\hadoop` et ajouter `C:\hadoop\bin` au PATH
(rouvrir le terminal ensuite).

Les avertissements `WARN NativeCodeLoader` et `incubator modules` sont normaux.

## Données

Télécharger le dataset sur https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume,
décompresser `Metro_Interstate_Traffic_Volume.csv.gz` et placer le CSV dans `data/`
(ou indiquer son chemin dans la variable d'environnement `TRAFFIC_CSV`).

## Exécution

```bash
./run_all.sh 30          # 30 = nombre de jours rejoués en streaming
```

ou étape par étape :

```bash
python src/01_eda_preparation.py
python src/02_prediction.py        # ~10 min en local (4 cœurs)
python src/03_congestion.py
python src/05_streaming.py --days 30 --interval 1
```

Chaque étape vérifie que la précédente a bien produit ses fichiers et s'arrête sinon avec un message clair.

Le streaming peut aussi tourner en deux terminaux :
`python src/05_streaming.py --no-simulator --timeout 300` puis
`python src/04_stream_simulator.py --days 30 --interval 2`.

Pour un cluster, définir `SPARK_MASTER` (ex. `yarn`, `spark://hote:7077`) ; la mémoire du driver se règle avec `SPARK_DRIVER_MEMORY`.
