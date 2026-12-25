# TrafficFlow-AI-PySpark: Repository Audit

*Audit date: 2026-12-25. Scope: every file in the repository: `src/*.py`, `Traffic_Project.ipynb`,
README, requirements, run scripts, `outputs/metrics/*.json`, `models/`, `data/`, `stream/`, `rapport/`.*

Every finding below cites the file and line it comes from, or the metric file that shows it. I checked the
data-quality claims against the raw CSV (`data/Metro_Interstate_Traffic_Volume.csv`).

---

## 0. Execution environment at audit time

| Check | Result | Consequence |
|---|---|---|
| Python | 3.13 default, 3.12 available | `requirements.txt` pins `pyspark==4.0.1`; README recommends 3.10–3.12 |
| Java | **not installed**: `JAVA_HOME=C:\Program Files\Java\jdk-17` points to a missing folder | Spark cannot start on this machine |
| pyspark | not installed in any interpreter | — |
| Docker | CLI 29.6 installed, **daemon not running** | No containerised Spark either |
| Node | 20.20 / npm 10.8 | Frontend tooling available |
| Git | the folder is **not a git repository** | There is no change history and nothing to roll back to |

**Consequence:** none of the existing metrics could be reproduced during this audit. They were produced
on another machine. The Spark tests added in Phase 1 skip cleanly until Java 17/21 and pyspark are
installed (see §6).

---

## 1. Existing architecture

```
data/Metro_Interstate_Traffic_Volume.csv  (48,204 raw rows)
        │
        ▼
src/01_eda_preparation.py ── common.clean / add_calendar_features / add_lag_features
        │   → data/traffic_clean.parquet, data/traffic_features.parquet, eda_* figures, eda_stats.json
        ▼
src/02_prediction.py ── LR / RF / GBT, scenario A (calendar+weather) and B (+lags), naive baselines
        │   → models/pred_A, models/pred_B, data/test_predictions.parquet, prediction_metrics.json
        ▼
src/03_congestion.py ── quantile levels (P50/P75/P90), KMeans check, RF classifier, z-score anomalies
        │   → models/congestion_clf, data/profil_habituel.parquet, congestion_{metrics,config}.json
        ▼
src/04_stream_simulator.py ── writes one CSV per replayed day to stream/input/
src/05_streaming.py ── Structured Streaming, file source:
        Q1 foreachBatch: clean → lags from 170 h in-memory history → model B (A fallback)
                          → level (thresholds) + RF level → z-score alerts → Parquet
        Q2 sliding windows 3 h / 1 h, 6 h watermark → Parquet
        → streaming_metrics.json, stream_* figures
```

Everything is file-based: Parquet, JSON and PNG. There is no database, API, UI or experiment tracking.
`Traffic_Project.ipynb` (83 cells, no saved outputs) is a self-contained **copy** of the same pipeline
in English. It re-defines `clean`, the feature functions and the training loop instead of importing `src/`.
`rapport/` contains only `build_report.js`, which generates a .docx from the metrics. The report itself is not committed.

### Recorded results (`outputs/metrics/`, not reproduced in this audit)

| Item | Value |
|---|---|
| Raw rows / distinct hours / coverage | 48,204 / 40,575 / 77.2 % of expected hours |
| Largest gap | 2014-08-08 → 2015-06-11 (7,387 h) |
| Train / test (rows with all lags) | 24,738 (Oct 2012–Sep 2017) / 8,629 (Oct 2017–Sep 2018) |
| Best naive baseline (day×hour×holiday profile) | RMSE 435, MAE 259, R² 0.951 |
| Scenario A best (GBT, see §3.1) | RMSE 399, MAE 246, R² 0.959 |
| Scenario B best (RF) | RMSE 235, MAE 152, R² 0.986 |
| Congestion RF classifier (test) | accuracy 0.905, macro recall: Dense 0.78, Congestionné 0.90 |
| Anomalies (test year, \|z\| ≥ 2.5) | 153 drops, 53 spikes |
| Streaming (60 days replay) | MAE 156, level accuracy 0.91, **mean batch latency 41 s** |

---

## 2. Strengths (keep these)

1. **Chronological split** (`common.py:33-35`): train before Oct 2017, test the last year, validation
   is the last 6 months of train. There is no random split.
2. **Gap-aware lags** (`common.py:197-215`): lags come from a self-join on `ts + INTERVAL h HOURS`, not
   from `F.lag()`. Across the 2,588 gaps in the series, a lag is therefore never silently shifted. This is correct and uncommon.
3. **Honest baselines**: the day×hour profile and h-1/h-168 persistence. The report shows scenario A
   beats the profile only modestly (399 vs 435 RMSE).
4. **Explicit schema** for CSV reads (`common.py:74-84`) instead of inference.
5. **Documented cleaning decisions** (`common.py:122-134`): dedup by severity, 0 K temperatures, the
   9,831 mm rain outlier, holiday propagation. These checks hold against the raw CSV: the 5,445 duplicated
   hours always carry the **same** `traffic_volume`, and holiday labels appear only at midnight.
6. **Class weighting** for the imbalanced congestion levels (`03_congestion.py:146-150`).
7. **Atomic file writes** in the simulator (`.tmp` + `os.replace`, `04_stream_simulator.py:48-50`).
8. **Full PipelineModel persistence**, so streaming reuses the same encoding stages.
9. Clear error messages when a previous step has not run (`common.require`).

---

## 3. Problems found

Severity: **H** = results or correctness are wrong; **M** = reliability or maintainability risk; **L** = minor.

### 3.1 Data leakage / validation

| # | Sev | Finding | Evidence |
|---|---|---|---|
| L1 | **H** | **Final model chosen on the test set.** Hyper-parameters are tuned on validation, but the winning *family* is picked by `min(final, key=test rmse)`. That makes the reported test score optimistically biased. In scenario A this changed the outcome: validation prefers RandomForest (326.2 vs 331.4), but GBT was saved because it was 5 RMSE better on test (399 vs 404). The notebook has the same bug. | `02_prediction.py:97` (before fix); notebook cell `run_scenario`; `prediction_metrics.json` `recherche` vs `final` |
| L2 | M | **Weather is an oracle.** Scenarios A and B and the classifier use the *observed* weather of the target hour. In real forecasting you would only have a weather forecast. The effect is probably small, because weather importance is low, but the report should state it. | `common.NUM_BASE`, `02_prediction.py` docstring "si la météo est prévue" |
| L3 | L | Monthly temperature means used for imputation are computed on the full dataset, test year included. Measured impact: 10 rows, all in 2014 (train), with means differing by ≤ 1.06 K. Negligible, but the pattern should not be copied into streaming or serving. | `common.py:148-152` |
| L4 | M | **"h+1 prediction" is really "hour *t* given data up to *t-1*"** with the oracle weather of *t*. Only horizon 1 exists. Multi-horizon (3/6/24 h) needs a direct or recursive strategy with horizon-specific lags (`lag_h`, `lag_24h` only valid for h ≤ 24). | `common.LAGS`, `02_prediction.py` |
| L5 | L | `dropna(subset=LAG_COLS)` removes 7,208 rows from both scenarios so that A and B are compared on the same hours. This is fair, but scenario A is never evaluated on the hours where it would actually be used: streaming falls back to A exactly when lags are missing. | `02_prediction.py:127-132`, `05_streaming.py:105-107` |

### 3.2 Model evaluation

| # | Sev | Finding |
|---|---|---|
| E1 | M | Single test year and a single 6-month validation window. There is no rolling-origin backtest, no per-season or per-period breakdown, and no residual analysis beyond MAE per hour. |
| E2 | M | No seasonal-naive baseline at **h-24**. h-1 and h-168 persistence exist; h-24 is the natural daily baseline. |
| E3 | L | `metrics()` reports MAPE only for volume > 500, which is well-motivated. The RF classifier reports `weightedRecall` as "recall" and gives no **macro** F1; with imbalanced classes, macro-F1 should be the headline number. |
| E4 | M | **Congestion labels come from volume quantiles.** Volume is not congestion: under true congestion, flow *drops*, as the z-score docstring itself notes. "Congestionné" means "top 10 % of hourly volume". The KMeans check agrees with the quantiles only **48 %** of the time (`concordance_avec_quantiles: 0.48`). That contradicts the notebook's claim that KMeans "confirms" the levels. |
| E5 | L | The streaming `CONGESTION` alert is `level == 3`, i.e. volume ≥ P90. It fires on almost every weekday rush hour (178 of 201 alerts), which makes it noise rather than an alert. |
| E6 | L | Anomaly z-score uses `greatest(sigma, 1)`, a single profile mean/std per (dow, hour, holiday) cell over 5 years, and no trend adjustment. There are no labelled incidents, so precision and recall of anomalies are unknown. |
| E7 | M | No run metadata: no dataset hash, code version, Spark version or timestamp is saved with the models. Every run overwrites `models/pred_*`, so there is no versioning or rollback. |

### 3.3 Spark operations / performance

| # | Sev | Finding |
|---|---|---|
| S1 | M | `add_lag_features` performs **5 self-joins** (3 lags + 2 helper lags). This is acceptable in batch at 40k rows, but it is repeated on every micro-batch in streaming over history + new rows. |
| S2 | **H** | **Streaming latency: 41 s per micro-batch** for 24 rows (`streaming_metrics.json`). Causes in `process()`: 4 `localCheckpoint()` calls, `isEmpty()` twice, 3 model transforms, 2 driver `collect()`/`first()` actions, the history re-union, and a `max(ts)` action. Fine for a demo; unusable for anything close to real time. |
| S3 | L | `01_eda_preparation.py:81` runs one `count()` job per correlation column just to test non-emptiness. `Window.orderBy("ts")` without a partition (`:58`) pulls everything into one partition. This is harmless at this size, but Spark warns. |
| S4 | L | Full `toPandas()` of every row for histograms and the streaming evaluation (`01:88`, `03:127`, `05:180`). OK at 40k rows; does not scale. |

### 3.4 Streaming reliability

| # | Sev | Finding | Evidence |
|---|---|---|---|
| R1 | **H** | **No restart/recovery.** Checkpoints and outputs are deleted at every start (`shutil.rmtree`). The 170-hour history and `state["batches"]` live in driver memory, so a crash loses them. A restart re-reads everything from scratch. | `05_streaming.py:65-66, 81-85` |
| R2 | **H** | **Q2 window averages were biased by duplicate rows.** Q2 aggregates the raw stream, and the raw data has 5,445 hours with 2+ rows, one per weather condition. Those hours were counted 2–3× in `volume_moyen_3h` and `n_releves`. **Fixed in Phase 1** (see §5). | `05_streaming.py:152-158` |
| R3 | M | Q1 dedups only *within* a micro-batch. A duplicate hour arriving in a later file is processed twice and appended twice. | `common.clean` applied to `batch_df` |
| R4 | M | `clean()` on a micro-batch computes the temperature imputation mean and the holiday propagation **from that batch only**. This works only because the simulator emits files aligned on midnight; `--hours-per-file` values that don't divide 24 break holiday propagation. | `05_streaming.py:96`, `04_stream_simulator.py:44` |
| R5 | M | Q1 and Q2 read the source independently (two file scans), and `foreachBatch` output is append-only Parquet with no idempotency key. A replayed batch after failure would duplicate rows. |
| R6 | L | The `--no-simulator` path waits only on `q1`, while Q2 can fail silently. There is no `StreamingQueryListener` and no metrics beyond the per-batch print. |
| R7 | L | Timestamps are local Minneapolis time, parsed as UTC (`spark.sql.session.timeZone=UTC`). DST transitions create a missing hour in March and a merged duplicate hour in November. This is consistent across the code but undocumented. |

### 3.5 Architecture / maintainability

| # | Sev | Finding |
|---|---|---|
| A1 | M | Scripts are named `01_…py`, so they cannot be imported normally. `05_streaming.py` uses `importlib.import_module("04_stream_simulator")`. Business logic (training loops, metrics, level thresholds, z-score) lives inside `main()` functions, so it is untestable and cannot be reused by an API. |
| A2 | M | `level_expr` is **duplicated** in `03_congestion.py` and `05_streaming.py`. The notebook duplicates all of `common.py`. |
| A3 | M | Library functions call `sys.exit()` (`common.py:61, 113, 227`), which kills any host process such as an API server. They should raise exceptions. |
| A4 | L | Importing `common` has side effects: it creates directories and reconfigures stdout. |
| A5 | L | Mixed French/English identifiers and output keys (`meilleur`, `seuils_quantiles`, `CHUTE_ANORMALE`). The JSON keys are a de-facto API that `rapport/build_report.js` depends on. |
| A6 | L | `feature_importance` maps names to importances **by position** (`02_prediction.py:107-109`). The mapping is correct today: the one-hot slots follow `StringIndexer.labels` order, and the list is truncated to the vector length. But it depends silently on the `VectorAssembler` input order. Phase 2 should read the names from the assembled column's ML attribute metadata instead. |

### 3.6 Dependencies, security, repo hygiene

| # | Sev | Finding |
|---|---|---|
| D1 | M | `requirements.txt` has lower bounds only (`pandas>=2.0`, `numpy>=1.24`, …), so installs are not reproducible. There is no dev requirements file and no lock file. |
| D2 | M | **Third-party Windows binaries** (`hadoop/bin/winutils.exe`, `hadoop.dll`) are committed. `setup_windows.ps1` downloads them from a personal GitHub repository over raw.githubusercontent with **no checksum verification**: a supply-chain risk. They belong outside version control, with a pinned SHA-256. |
| D3 | M | **~1,700 generated files are committed**: `stream/checkpoints` (1,068), `stream/output` (596), `stream/input` (60), plus `src/__pycache__`. They are regenerated, and actually wiped, by every streaming run. |
| D4 | L | Derived Parquet files in `data/` (~4 MB) and 12 MB of models are committed. The models are worth keeping as reference artifacts until a registry exists (MLflow/DVC, Phases 3/7). |
| D5 | L | No `.gitignore`, no tests, no linter configuration, no CI. |
| D6 | — | No secrets, credentials, network services or user inputs exist yet, so there is no injection surface today. That changes in Phases 4–8: API input validation, DB credentials, LLM keys, tool permissions. |

---

## 4. Proposed solutions and priorities

| Priority | Item | Phase |
|---|---|---|
| P0 | Fix test-set model selection (L1); dedup in Q2 (R2); `.gitignore`; test + lint scaffolding | **1 (done)** |
| P0 | Install Java 17 + pyspark (or start Docker) and **re-run 01→03** so the metrics match the fixed code | 1 (blocked on environment) |
| P1 | Move logic out of the numbered scripts into an importable package (`trafficflow/`: `io`, `cleaning`, `features`, `congestion`, `anomaly`, `training`, `evaluation`). Keep `src/0X_*.py` as thin CLI wrappers so `run_all.*` and the report keep working. Replace `sys.exit` with exceptions (A1–A4) | 2 |
| P1 | Add an h-24 baseline, macro-F1, residual analysis, a per-period breakdown and a rolling-origin backtest. Add direct multi-horizon models (h = 1, 3, 6, 24) with horizon-valid lags only (E1–E3, L4). Document the weather oracle (L2) | 3 |
| P1 | Rename the congestion levels in the UI and docs to "relative traffic intensity". Drop or rework the P90 `CONGESTION` alert (E4, E5) | 3 / 5 |
| P1 | Persist the streaming state: keep checkpoints across restarts, cross-batch dedup with watermark, an idempotent sink (upsert to PostgreSQL keyed by `ts`), history read from the DB instead of driver memory (R1, R3, R5) | 6 |
| P2 | Model registry, run metadata, promotion thresholds (E7) | 3 / 7 |
| P2 | FastAPI + PostgreSQL reading **precomputed** outputs. No SparkSession per request; models served by a dedicated scorer | 4 |
| P2 | Pin dependency ranges; verify winutils checksums; delete `stream/` and `__pycache__` after confirmation (D1–D3) | 1 / 9 |

### Constraints to keep in mind for later phases

* The dataset ends in **September 2018**. No phase may present replayed data as live. The "current"
  traffic shown in the UI is the latest replayed observation, labelled as replay.
* "Prediction for the next hour" means the model B forecast for the hour after the last replayed
  observation, using observed (oracle) weather. That limitation has to be shown in the UI.
* A forecast horizon may appear in the API or UI only after Phase 3 has trained and evaluated it.

---

## 5. Phase 1: changes made

| Change | Files | Verified by |
|---|---|---|
| Model family chosen by **validation** RMSE; the test year is used only for reporting. Selection extracted to a pure, tested module. Validation metrics are now saved next to test metrics, and `critere_selection` is recorded in `prediction_metrics.json` | `src/model_selection.py` (new), `src/02_prediction.py`, `Traffic_Project.ipynb` (`run_scenario`) | `tests/test_model_selection.py` (passes). Spark run **not** executed |
| Q2 sliding windows: null filter + `dropDuplicates(["ts"])` under the existing 6 h watermark, before aggregation (bounded state) | `src/05_streaming.py` | Static review only (Java unavailable). The dedup is safe: duplicate rows never disagree on volume (checked on raw CSV) |
| File handle closed when reading `congestion_config.json` | `src/05_streaming.py` | — |
| `.gitignore` (venvs, caches, `stream/`, derived Parquet, `hadoop/`, `.env`) | `.gitignore` | — |
| `pyproject.toml` (pytest + ruff config), `requirements-dev.txt` | new | `ruff`, `pytest` run |
| Spark unit tests pinning cleaning and feature behaviour (dedup severity, 0 K imputation, rain outlier, holiday propagation, gap-aware lags, calendar flags). They skip when no JVM is available | `tests/conftest.py`, `tests/test_preprocessing.py` | **Skipped here** (no Java / pyspark) |

### Re-run of steps 01–03 after the fixes (Docker, Java 17.0.21, PySpark 4.0.1)

The run reproduced every recorded number exactly: baselines, all 6 test scores, validation scores,
thresholds, KMeans, RF classifier and anomaly counts. So the original results are reproducible. The only
differences are those the fix was expected to cause:

| Item | Before (test-selected) | After (validation-selected) |
|---|---|---|
| Scenario A saved model | GBT, test RMSE 399.1 / MAE 246.0 | **RandomForest**, test RMSE 404.0 / MAE 244.9 |
| Scenario A top importances | hour_cos 0.50, hour 0.18, is_rush 0.08 | hour_cos 0.46, hour 0.25, is_rush 0.11 |
| Level via regression `pred_A` (accuracy / F1) | 0.858 / 0.857 | 0.848 / 0.846 |
| Scenario B | RandomForest (unchanged) | RandomForest (unchanged) |

The 5-point RMSE gap between GBT and RF on test is within what a single test year can resolve. Choosing on
validation is the methodologically sound choice, not a loss of accuracy.

**New finding from this re-run: R8 (M), driver time zone.** All timestamps in `eda_stats.json`
moved by one hour (`2012-10-02 10:00` → `09:00`). The **new** values match the raw CSV. PySpark's
`collect()`/`first()` turns `TimestampType` values into the Python process's *local* time zone,
ignoring `spark.sql.session.timeZone=UTC`. The original run was on a UTC+1 host; the container runs in UTC.
Metrics are unaffected, since splits, joins and windows run inside Spark. But every timestamp collected to the
driver depends on the host time zone: reported periods, the streaming history cutoff (`05_streaming.py:145-146`),
and figure axes built from `collect()`. Fix in Phase 2: force the driver process to UTC.

### Not changed on purpose
* The 15 ruff findings in the legacy scripts (long lines, 2 unused imports, 1 dead variable) are
  cosmetic. `ruff --fix` would reorder `matplotlib.use("Agg")` after the pyplot import in `viz.py`
  and break headless plotting, so the cleanup is left to the Phase 2 refactor.
* Generated files under `stream/` and `src/__pycache__` are ignored but **not deleted**: there is no git history to recover them from, and deletion awaits confirmation.

### Test status at the end of Phase 1

```
pytest: 4 passed, 5 skipped (Spark tests: pyspark/Java not available)
ruff:   15 findings in legacy src/ (cosmetic, listed above); 0 in new code
py_compile src/*.py: OK
```

---

## 6. Phase 2: refactoring into the `trafficflow` package

**Goal:** make the pipeline importable and testable (needed by the API, streaming and MLOps phases)
without changing any result.

| Audit item | Change |
|---|---|
| A1 | Logic moved from the numbered scripts to `src/trafficflow/`: `config`, `errors`, `spark`, `io`, `cleaning`, `features`, `modeling`, `model_selection`, `congestion`, `levels`, `streaming`, `simulator`, `viz`, `cli`. `src/0X_*.py` are now entry points (argument parsing, plots, JSON) that produce the same files with the same JSON keys, so `run_all.*` and `rapport/build_report.js` are unaffected. `05_streaming.py` no longer needs `importlib` to load the simulator |
| A2 | `level_expr`, the encoding stages and the profile/z-score logic exist once (`congestion.py`, `modeling.py`). `levels.level_of` is a pure-Python twin of `level_expr`, so the API does not need Spark |
| A3 | Library code raises `TrafficFlowError` subclasses. Only `cli.run_cli` turns them into `[ERREUR] …` and exit code 1 |
| A4 | Importing the package has no side effects. Folders are created and the console is configured by `run_cli` |
| A6 | Feature-importance names come from the vector's ML attribute metadata, not from list positions |
| R8 | `get_spark()` pins the driver process to UTC (`TZ` + `time.tzset()` on POSIX). `run_all.sh`/`run_all.ps1` export `TZ` before Python starts, because Windows has no `tzset`. **Windows behaviour not verified** (no local JVM) |
| Streaming | Per-batch scoring (`streaming.score_observations`) and window aggregation (`streaming.window_aggregates`) are plain DataFrame functions, unit-tested on static DataFrames |
| Lint | All 15 legacy ruff findings fixed (the dead `daily` DataFrame in `05_streaming.py` removed). `ruff check src tests` is clean |
| Packaging | `pyproject.toml` makes `trafficflow` installable (`pip install -e .`), with dependencies read from `requirements.txt` |

`src/common.py` remains as a re-export shim for external users of the old module.

### Verification (Docker, Java 17, PySpark 4.0.1)

* `pytest`: **26 passed** in the container. Locally without Java: 14 passed, 12 skipped.
* Re-run of 01–03 with the refactored code: `eda_stats.json`, `congestion_metrics.json` and
  `congestion_config.json` are **byte-identical** to the previous commit. In `prediction_metrics.json`, only training
  durations differ. Figures are byte-identical.
* 7-day streaming replay: batch MAE equals the committed 60-day run wherever every row used model B.
  Small differences appear on the 0.6 % of rows that fall back to model A (now RandomForest, see §5). Batch
  start times now read `00:00` instead of `01:00`, which confirms the R8 fix. Q2 produced 161 windows with
  the dedup in place.
* The committed `streaming_metrics.json` (60 days, pre-fix) was kept as the reference rather than replaced by
  the 7-day smoke test. It will be regenerated in Phase 6.

## 7. Phase 3: evaluation and model management

| Audit item | Change |
|---|---|
| E1 | Added a 24-hour seasonal baseline. Every baseline is also computed on validation, because the promotion gate must not look at the test year |
| E2 | Hyper-parameters, family and promotion are all decided on validation (Apr–Sep 2017). The test year is reported once (`evaluation.py`) |
| E3 | Residual analysis on test by hour, day type, month and period (`residus_test`), plus F1 per level and macro F1 for the classifier |
| E4 | Split-conformal 90 % prediction intervals, with half-widths per hour taken from validation residuals. Coverage is **measured** on test (`intervalles_90`) |
| E5 | Direct models for h = 1, 3, 6, 24 (`horizons.py`, `06_forecast_horizons.py`). Each uses only information known at t − h, including the weather observed at the origin (decision D5) |
| D-model | `model_card.json` next to each model holds the dataset SHA-256, git revision, versions, parameters and metrics. `model_store.py` handles candidates, the promotion gate (`promotion.py`), the archive and rollback (decision D4) |

### Results (Docker, Java 17, PySpark 4.0.1; test year Oct 2017 – Sep 2018)

| Model | Test RMSE | MAE | R² | Best baseline RMSE | Gain | 90 % interval coverage (test) | Mean width |
|---|---|---|---|---|---|---|---|
| forecast_h1 | 235.9 | 152.5 | 0.986 | 435.0 | 45.8 % | 0.899 | 637 |
| forecast_h3 | 317.9 | 196.6 | 0.974 | 432.2 | 26.5 % | 0.879 | 759 |
| forecast_h6 | 358.2 | 214.5 | 0.967 | 430.7 | 16.8 % | 0.874 | 812 |
| forecast_h24 | 385.7 | 226.2 | 0.962 | 433.1 | 10.9 % | 0.865 | 821 |
| pred_B (h+1, target-hour weather) | 235.0 | 151.9 | 0.986 | 435.0 | 46.0 % | 0.896 | 637 |

* RandomForest won on validation at every horizon. The best baseline is always the mean (weekday, hour,
  holiday) profile.
* **Target-hour weather is worth almost nothing at h+1.** `forecast_h1` (origin weather only) is within 1 RMSE of
  scenario B, which uses the observed weather of the target hour, information a real forecast would not have.
* Interval coverage falls below the 90 % target as the horizon grows (86.5 % at h+24). Validation residuals
  slightly under-estimate test errors. These intervals are calibrated but not guaranteed.
* All six regressors passed the gate and were promoted. pred_A and pred_B replaced pre-Phase-3 models that had no
  card, so they were compared with baselines only. The previous files are in `models/archive/` (git-ignored).
  The retrained pred_A/pred_B reproduce the earlier test metrics exactly.
* The congestion classifier has a card but is **not gated**. Gating it needs a validation split and a
  higher-is-better (F1) policy, which is planned with MLflow in Phase 7.

### Fix made after the run

The decision record for pred_A/pred_B listed both "no production model: first promotion" and "production model
has no model card". `promote_if_better` now keeps only the second, and the existing JSON was corrected the same
way. A test covers the case.

### Tests

* Host (no Java): 23 passed, 19 skipped. `horizons.py` now imports pyspark lazily, so its column definitions
  load without Spark (the API needs them).
* `ruff check src tests backend`: clean.

## 8. Phase 4: FastAPI and PostgreSQL

Design decisions D7–D9 are in [DECISIONS.md](DECISIONS.md).

| Area | What exists |
|---|---|
| Schema | 8 tables (observations, aggregates, predictions, congestion classifications, anomalies, model metadata, model evaluations, system events), created by an Alembic migration. `alembic check` reports no drift against the SQLAlchemy models |
| Batch scoring | `src/07_batch_scoring.py` applies the **production** models to the test year and writes `data/results/*.parquet` (git-ignored, regenerated) |
| Loader | `python -m app.etl.load_outputs` is pandas/pyarrow only. Idempotent upserts load observations, results and model cards, and record `load_completed` / `load_failed` in `system_events` |
| API | 17 endpoints under `/api/v1` plus `/health` and `/ready` (the assistant endpoint comes in Phase 8): traffic, analytics, predictions (list, models, online predict), congestion, anomalies, monitoring (models, drift, system), and a WebSocket `/live`. Inputs are validated (date ranges, pagination ≤ 5000, horizon, enum filters). Responses use one envelope, structured JSON logs carry an `x-request-id`, and errors never expose stack traces |
| Provenance | Every row and response carries its source. “Current” is the latest stored hour. The WebSocket pushes only rows written by a streaming job (`stream_replay` / `kafka`). Drift answers `not_computed` until Phase 7 |

### Verification

* **Database cross-check.** After loading, SQL recomputed from the `predictions` table reproduces the pipeline's
  test metrics exactly. RMSE was 235.9 / 317.9 / 358.2 / 385.7 and interval coverage 0.899 / 0.879 / 0.874 /
  0.865 for h = 1 / 3 / 6 / 24. Classifier accuracy is 0.9052 over 8,629 hours. Anomalies: 206 (153 drops,
  53 spikes), as in `congestion_metrics.json`.
* **Training/serving skew.** Online forecasts (Spark model server in the dev container, against PostgreSQL)
  were requested for test-year origins at h = 1, 6 and 24. Each equals the batch backtest value for the same
  target, to the online response's 0.1 rounding. Latency is about 61 s for the first request (JVM and model
  load) and about 5 s afterwards.
* **Smoke test.** All 17 read endpoints return 200 against PostgreSQL with the full dataset (40,575 hours).
* **Tests.** Backend: 21 tests, all run with Java and PostgreSQL. 15 run on the host with SQLite. 5 need
  `TEST_POSTGRES_URL` (they apply the Alembic migration to a disposable database, call every endpoint, and compare
  aggregates with SQLite). 1 needs Java. Pipeline: 42 passed in the container. ruff is clean.

### Bugs found by running against real infrastructure (all fixed, each with a regression test)

| Bug | Why the unit tests missed it |
|---|---|
| Upsert of model evaluations touched the same key twice in one statement, which PostgreSQL rejects | SQLite accepts it |
| Upsert chunks were sized from the dict keys. SQLAlchemy also binds defaulted columns (`created_at`), so 6,000 prediction rows × 11 parameters exceeded PostgreSQL's 65,535 limit | The seed data is small |
| The model server passed PostgreSQL booleans (`is_holiday`) to a Spark `IntegerType` column | The API tests use a fake model server |

### Known limitations

* Online prediction needs a JVM in the API process. The production setup (Phase 9) will run the API in an image
  with Java, or turn serving off (`ENABLE_MODEL_SERVING=false`, endpoint returns 503).
* The holiday status of a target date beyond the dataset is unknown. It is assumed to be a non-holiday, and the
  response says so in `notes`.
* No authentication: the API is read-only except `POST /predict`, which only writes its own `online`
  predictions. Authentication and rate limiting are to be decided with deployment (Phase 9).
* `traffic_aggregates` exists in the schema but is not filled yet. Analytics aggregate on the fly, which takes
  under 1 s on 40 k rows.

## 9. Phase 5: React dashboard

Design decision D10 is in [DECISIONS.md](DECISIONS.md).

| Page | Content (all served by the API) |
|---|---|
| Overview | Latest stored hour, intensity level, usual volume and z-score, last 7 days of h+1 backtest forecasts with intervals, per-horizon test metrics, anomaly count, key component status |
| Live monitoring | WebSocket `/api/v1/live` with reconnection. Rows are labelled with their source, replays carry a warning, and the page stays empty without a streaming job |
| Prediction | Online forecast form (only horizons with a production model; explains 503 and Spark cold start) and a weekly backtest explorer per horizon |
| Intensity & anomalies | Level definition and thresholds, level mix by hour, classifier metrics and confusion matrix, paginated anomaly list with its limitations |
| Historical analytics | Period filter, hourly profiles by day type, weekday × hour heatmap, monthly trend, volume distribution, weather and temperature (correlation only) |
| AI assistant | Reports "not available" until Phase 8, with a disabled input |
| Model monitoring | RMSE by horizon (validation vs test), measured interval coverage, drift status, registry cards with provenance and promotion reasons |
| System health | Component status (icon + label) refreshed every 15 s, recent system events |

### Verification

* `npm run build` (strict TypeScript + Vite) passes. Pages are lazy-loaded, so the entry chunk is 308 kB
  (97 kB gzip).
* `npm test`: 16 tests (vitest + Testing Library). They cover formatting without time-zone shifts, the level
  rule (same boundaries as `trafficflow.levels`), API error handling, and the honest states: assistant unavailable,
  503 on predict, unreachable API, empty live feed, and the replay warning.
* Every page was rendered with headless Chrome against the real API (PostgreSQL, Spark model server) and checked by
  eye. That check led to these fixes: invisible axis labels, adjacent intensity levels too close in colour, pred_A/pred_B
  rows in the per-horizon table, and a long error event breaking the events table.
* Backend changes in this phase: `processing_errors` now reports only failures not superseded by a later
  successful run of the same component (test added), and loader error events keep only the first line of the
  error, capped at 500 characters.

### Known limitations

* The dashboard has no authentication, like the API (Phase 9).
* Interface text is English, while some API-provided details (system component details, notes on online
  forecasts) are French. The API keeps them as-is, and the dashboard shows them as secondary text.
* The WebSocket path was checked against the real API, but with no streaming job yet, only the empty state has
  been seen with real data. The populated state is covered by a component test until Phase 6 provides a replay
  source.
* Browser support was checked in Chrome only.
