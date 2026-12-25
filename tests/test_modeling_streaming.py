"""Spark ML pipeline helpers and the streaming transformations, on synthetic data."""
import pytest

pytestmark = pytest.mark.spark

TH = [1500.0, 2500.0, 4000.0]


@pytest.fixture(scope="module")
def fitted(synthetic_features):
    """Small but real models: LR for A and B, the RF level classifier."""
    from pyspark.ml.regression import LinearRegression

    from trafficflow.congestion import build_level_classifier, level_expr, with_class_weights
    from trafficflow.features import FEATURES_A, FEATURES_B, LAG_COLS
    from trafficflow.modeling import build_pipeline

    train = synthetic_features.dropna(subset=LAG_COLS)
    lr = lambda: LinearRegression(featuresCol="features", labelCol="traffic_volume", regParam=0.1)
    model_a = build_pipeline(FEATURES_A, lr(), scale=True).fit(train)
    model_b = build_pipeline(FEATURES_B, lr(), scale=True).fit(train)
    lvl_train = with_class_weights(train.withColumn("level", level_expr("traffic_volume", TH)))
    clf = build_level_classifier(FEATURES_B).fit(lvl_train)
    return model_a, model_b, clf


def test_regression_metrics_perfect_prediction(spark):
    from trafficflow.modeling import regression_metrics

    df = spark.createDataFrame([(1000.0, 1000.0), (2000.0, 2000.0), (100.0, 100.0)],
                               ["traffic_volume", "prediction"])
    m = regression_metrics(df)
    assert m["rmse"] == 0 and m["mae"] == 0 and m["r2"] == 1
    assert m["mape_pct_vol>500"] == 0


def test_feature_names_follow_assembler_metadata(synthetic_features):
    from pyspark.ml.regression import RandomForestRegressor

    from trafficflow.features import FEATURES_A, LAG_COLS
    from trafficflow.modeling import build_pipeline, feature_importance, feature_names

    train = synthetic_features.dropna(subset=LAG_COLS)
    model = build_pipeline(FEATURES_A, RandomForestRegressor(
        featuresCol="features", labelCol="traffic_volume", numTrees=5, seed=1)).fit(train)
    out = model.transform(train)
    names = feature_names(out)
    assert names[:len(FEATURES_A)] == FEATURES_A
    assert all(n.startswith("weather_ohe") for n in names[len(FEATURES_A):])
    imp = feature_importance(model, out)
    assert set(imp) == set(FEATURES_A) | {"weather_main (toutes catégories)"}
    assert sum(imp.values()) == pytest.approx(1.0, abs=1e-3)
    assert max(imp, key=imp.get) in {"hour", "is_rush", "hour_sin", "hour_cos"}


def test_score_observations_uses_b_only_when_all_lags_exist(spark, synthetic_features, fitted):
    from trafficflow.congestion import build_profile
    from trafficflow.features import LAG_COLS
    from trafficflow.streaming import SCORED_COLUMNS, score_observations

    model_a, model_b, clf = fitted
    profile = build_profile(synthetic_features)
    res = score_observations(synthetic_features, model_a, model_b, clf, TH, profile, 2.5)
    assert res.columns == SCORED_COLUMNS
    assert res.count() == synthetic_features.count()      # nothing dropped or duplicated
    has_lags = " AND ".join(f"{c} IS NOT NULL" for c in LAG_COLS)
    joined = res.join(synthetic_features.select("ts", *LAG_COLS), "ts")
    assert joined.filter(has_lags).filter("modele != 'B'").count() == 0
    assert joined.filter(f"NOT ({has_lags})").filter("modele != 'A'").count() == 0
    assert res.filter("pred_level IS NULL OR level IS NULL").count() == 0
    # level 3 without anomaly -> high-intensity code
    assert res.filter("level = 3 AND abs(z) < 2.5").filter("alerte != 'CONGESTION'").count() == 0


def test_window_aggregates_ignore_duplicate_rows(spark):
    from trafficflow.io import RAW_SCHEMA, with_event_time
    from trafficflow.streaming import window_aggregates

    rows = [("None", 275.0, 0.0, 0.0, 40, "Clouds", "c", "2016-02-01 00:00:00", 100),
            ("None", 275.0, 0.0, 0.0, 40, "Rain", "r", "2016-02-01 00:00:00", 100),   # duplicate hour
            ("None", 275.0, 0.0, 0.0, 40, "Clouds", "c", "2016-02-01 01:00:00", 400),
            ("None", 275.0, 0.0, 0.0, 40, "Clouds", "c", "2016-02-01 02:00:00", None)]  # malformed
    raw = with_event_time(spark.createDataFrame(rows, RAW_SCHEMA))
    win = {str(r["debut"]): r for r in window_aggregates(raw).collect()}
    w = win["2016-02-01 00:00:00"]
    assert w["n_releves"] == 2                    # 00:00 counted once, null volume dropped
    assert w["volume_moyen_3h"] == pytest.approx(250.0)
    assert w["volume_max_3h"] == 400
