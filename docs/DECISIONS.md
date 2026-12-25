# Architecture decisions

Short records of the significant choices, why they were made, and what they cost. The numbering is
chronological. "Phase" refers to the plan in [PROJECT_AUDIT.md](PROJECT_AUDIT.md).

---

## D1. Model selection on validation only (Phase 1)

**Context.** `02_prediction.py` tuned hyper-parameters on validation, then chose the model family by
**test** RMSE (audit L1).
**Decision.** Choose both the setting and the family on validation (Apr–Sep 2017). The test year is evaluated
once, for reporting.
**Consequence.** Scenario A now saves RandomForest (validation RMSE 326 vs 331), not GBT. GBT was 5 RMSE
better on test, a difference within what a single test year can resolve.

## D2. Importable package, scripts as thin entry points (Phase 2)

**Decision.** Logic moves to `src/trafficflow/`, and `src/0X_*.py` keep only CLI, plotting and JSON. The JSON
keys and file names stay the same, so `rapport/build_report.js` and `run_all.*` keep working. The package
raises exceptions instead of calling `sys.exit` and has no import-time side effects.
**Why not a rewrite.** The original results could be reproduced byte-for-byte after the move, so the refactor
had a verifiable acceptance test.

## D3. Naive local timestamps end to end (Phases 2/4)

**Context.** The dataset gives Minneapolis wall-clock times without a zone. Spark runs with
`session.timeZone=UTC`, but `collect()` converts to the *driver's* zone (audit R8).
**Decision.** Treat every observation timestamp as a naive local time everywhere: Spark, the Parquet
files, and PostgreSQL `timestamp without time zone`. The driver is pinned to UTC, and the loader converts
Parquet instants back to naive UTC values, which restores the original wall-clock. Bookkeeping times
(`ingested_at`, `created_at`) are real UTC instants.
**Cost.** DST transitions appear as one missing hour in spring and one merged hour in autumn. This is
documented, not corrected.

## D4. File-based model lifecycle before MLflow (Phase 3)

**Decision.** Each model gets a `model_card.json` (dataset SHA-256, git revision, versions, parameters,
metrics), and promotion is an explicit gate (`promotion.decide`). The candidate must beat the best naive
baseline by ≥ 5 % and must not regress against production, both on validation metrics. Previous production
models are archived and can be restored with `python -m trafficflow.model_store rollback <name>`.
**Why not MLflow now.** Phase 7 brings MLflow. Building the policy and metadata first means MLflow
becomes a backend for the same lifecycle rather than a rewrite. The congestion classifier is not gated yet:
it needs a validation split and a higher-is-better (F1) policy.

## D5. Direct multi-horizon models without target-hour weather (Phase 3)

**Decision.** There is one model per horizon (1, 3, 6, 24 h), using only information available at t − h.
Weather is the weather observed at the origin. The dataset has no weather forecasts, and the observed
weather of the target hour would leak future information.
**Consequence.** Scenario B (h+1 with target-hour weather) remains as a reference for what that oracle is
worth. Comparing B with `forecast_h1` measures it.

## D6. Split-conformal prediction intervals (Phase 3)

**Decision.** Each interval half-width is the 90 % quantile of |residual| on validation, per hour of day.
It is cheap, model-agnostic, and its coverage is *measured* on test rather than assumed.
**Limitation.** It assumes validation errors are representative. Measured test coverage was 87–90 %
depending on horizon, slightly under the target at longer horizons.

## D7. Spark stays out of the request path (Phase 4)

**Decision.** The pipeline writes Parquet/JSON. `07_batch_scoring.py` applies the **production** models to the
test year. A loader (`backend/app/etl/load_outputs.py`, pandas/pyarrow, no Spark) upserts everything into
PostgreSQL. The API only reads PostgreSQL.
**Online forecasts.** `POST /predictions/predict` uses a single local SparkSession per API process, created
lazily, with models loaded once. Features come from `trafficflow.horizons`, the training code, so there is no
training/serving skew. Without Java the endpoint returns 503, and every other endpoint is unaffected.
**Alternative rejected.** Re-implementing the models outside Spark (e.g. exporting to ONNX or scikit-learn)
would remove the JVM but create a second implementation of the features to keep in sync.

## D8. One response envelope, explicit data provenance (Phase 4)

**Decision.** Every endpoint returns `{data, meta}` and every error `{error: {code, message, details}}`.
Rows carry a `source` (`historical`, `test_backtest`, `stream_replay`, `kafka`, `online`), and responses
carry `meta.data_as_of` and a notice. "Current traffic" is the latest stored observation (September 2018),
never the wall clock. Drift returns `status: not_computed` until Phase 7 produces a real report.

## D9. Portable SQL, two test tiers (Phase 4)

**Decision.** Analytics are plain `GROUP BY`s on calendar columns stored once per row. Quantiles use
`ORDER BY … OFFSET` instead of dialect functions. Unit tests run on in-memory SQLite. A second suite
(`TEST_POSTGRES_URL`) applies the Alembic migration to a real PostgreSQL, runs every endpoint, and checks that
the aggregates equal the SQLite ones.
**Why both.** SQLite alone missed a PostgreSQL-only failure (an upsert touching the same key twice in one
statement). The PostgreSQL tier caught it.

## D10. Dashboard: thin client, honest states (Phase 5)

**Decision.** The dashboard (`frontend/`, React 19, TypeScript, Vite, Tailwind 4, Recharts, React Query) only
calls the API. It holds no data and computes no metric. The development server proxies `/api` (WebSocket
included), so the browser sees one origin.
**Honesty rules carried into the UI.**
* Volume quantile levels are labelled *Low / Moderate / High / Very high intensity*, never "congestion", and
  each page restates their definition.
* "Current" is the latest stored hour (30 Sep 2018). Naive local timestamps are formatted as text and never
  shifted to the browser's time zone.
* Live monitoring shows only what a streaming job wrote. A replay carries a visible "replay of historical
  data" warning. With no source, the page stays empty and says why.
* Unavailable features (online forecasting without Spark, drift before Phase 7, the assistant before Phase 8)
  show an explicit state instead of placeholder values.
* Every chart has a table view, and status uses an icon plus a label, never colour alone. Chart colours come
  from a validated colour-blind-safe palette. The intensity ramp is one blue hue, validated as ordinal against
  the dark surface.

**Not added.** No state-management library beyond React Query, no component kit, no ESLint. Strict
TypeScript and the tests cover what these would check at this size.
