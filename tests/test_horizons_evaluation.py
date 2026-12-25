"""Multi-horizon features (no information after t-h) and evaluation helpers."""
from datetime import timedelta

import pytest

from trafficflow.horizons import baseline_columns, feature_columns, lag_columns


def test_feature_columns_depend_on_horizon():
    assert "lag_24h" in feature_columns(6)
    assert "lag_24h" not in feature_columns(24)       # t-24 is the origin itself at h=24
    assert not {"temp_c", "weather_main", "lag_1h"} & set(feature_columns(3))  # no target-hour weather
    assert baseline_columns(24)["pred_h24"] == "y_origin"
    with pytest.raises(ValueError):
        feature_columns(0)


@pytest.mark.spark
@pytest.mark.parametrize("h", [1, 3, 24])
def test_horizon_features_use_only_origin_information(synthetic_features, h):
    from trafficflow.horizons import add_horizon_features

    cal = synthetic_features
    vol = {r["ts"]: r["traffic_volume"] for r in cal.select("ts", "traffic_volume").collect()}
    weather = {r["ts"]: r["weather_main"] for r in cal.select("ts", "weather_main").collect()}
    rows = add_horizon_features(cal, h).dropna(subset=lag_columns(h)).collect()
    assert rows, "expected rows with complete lags"
    for r in rows[:200]:
        t = r["ts"]
        origin = t - timedelta(hours=h)
        assert r["y_origin"] == vol[origin]
        assert r["y_origin_1"] == vol[origin - timedelta(hours=1)]
        assert r["lag_168h"] == vol[t - timedelta(hours=168)]
        assert r["o_weather_main"] == weather[origin]
        if h < 24:
            assert r["lag_24h"] == vol[t - timedelta(hours=24)]
        # every volume-derived feature comes from hours <= t - h
        assert r["roll3_origin"] == pytest.approx(
            sum(vol[origin - timedelta(hours=k)] for k in range(3)) / 3)


@pytest.mark.spark
def test_origin_weather_reflects_deduplicated_hour(synthetic_features):
    """conftest duplicates hour #30 with 'Rain' (more severe than 'Clouds'): it is kept, and
    a horizon-h model sees it as origin weather at t = hour30 + h."""
    from trafficflow.horizons import add_horizon_features

    t30 = synthetic_features.orderBy("ts").collect()[30]["ts"]
    assert synthetic_features.filter(synthetic_features.ts == t30).first()["weather_main"] == "Rain"
    row = add_horizon_features(synthetic_features, 3).filter(f"ts = timestamp'{t30 + timedelta(hours=3)}'").first()
    assert row["o_weather_main"] == "Rain"


@pytest.mark.spark
def test_breakdown_and_residual_summary(spark):
    from trafficflow.evaluation import breakdown, residual_summary

    df = spark.createDataFrame([(8, 1000.0, 1100.0), (8, 2000.0, 2100.0), (9, 500.0, 400.0)],
                               ["hour", "traffic_volume", "prediction"])
    by = {r["hour"]: r for r in breakdown(df, "prediction", "hour")}
    assert by[8]["biais"] == 100.0 and by[8]["mae"] == 100.0 and by[8]["n"] == 2
    assert by[9]["biais"] == -100.0
    s = residual_summary(df, "prediction")
    assert s["moyenne"] == pytest.approx(-100 / 3, abs=0.1)


@pytest.mark.spark
def test_conformal_intervals_cover_and_floor_at_zero(spark):
    from trafficflow.evaluation import conformal_halfwidths, interval_coverage, with_intervals

    # validation residuals 0..99 at hour 8 -> 90 % quantile ~ 89-90
    val = spark.createDataFrame([(8, 1000.0 + i, 1000.0) for i in range(100)],
                                ["hour", "traffic_volume", "prediction"])
    hw = conformal_halfwidths(val)
    assert 88 <= hw["par_hour"][8] <= 91
    test = spark.createDataFrame([(8, 1050.0, 1000.0), (8, 1200.0, 1000.0), (3, 10.0, 20.0)],
                                 ["hour", "traffic_volume", "prediction"])
    out = with_intervals(test, hw)
    rows = {r["traffic_volume"]: r for r in out.collect()}
    assert rows[10.0]["pi_low"] == 0.0                      # unseen hour -> global width, floored at 0
    cov = interval_coverage(out)
    assert cov["couverture_observee"] == pytest.approx(2 / 3, abs=1e-4)


@pytest.mark.spark
def test_baselines_profile_and_persistence(spark):
    from trafficflow.evaluation import with_baselines

    cols = ["dayofweek", "hour", "is_holiday", "traffic_volume", "lag_1h"]
    train = spark.createDataFrame([(2, 8, 0, 6000, 5000), (2, 8, 0, 4000, 5000)], cols)
    target = spark.createDataFrame([(2, 8, 0, 5500, 5100), (3, 9, 0, 3000, 2900)], cols)
    rows = {r["dayofweek"]: r for r in with_baselines(train, target, {"pred_h1": "lag_1h"}).collect()}
    assert rows[2]["pred_profil"] == 5000.0
    assert rows[3]["pred_profil"] == 5000.0                 # unseen cell -> train mean
    assert rows[2]["pred_h1"] == 5100.0
