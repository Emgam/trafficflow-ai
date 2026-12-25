"""Traffic-intensity levels and anomaly scoring (trafficflow.congestion)."""
import pytest

from trafficflow.levels import level_name, level_of

TH = [3397.0, 4943.0, 5830.0]  # recorded P50/P75/P90 (outputs/metrics/congestion_config.json)


@pytest.mark.parametrize("volume,level", [
    (0, 0), (3396.9, 0), (3397, 1), (4942, 1), (4943, 2), (5829, 2), (5830, 3), (7280, 3)])
def test_level_of_boundaries(volume, level):
    assert level_of(volume, TH) == level


def test_level_name():
    assert level_name(6000, TH) == "Congestionné"
    assert level_name(100, TH) == "Fluide"


def test_level_of_rejects_bad_thresholds():
    with pytest.raises(ValueError):
        level_of(100, [3, 2, 1])
    with pytest.raises(ValueError):
        level_of(100, [1, 2])


@pytest.mark.spark
def test_level_expr_matches_level_of(spark):
    from trafficflow.congestion import level_expr

    vols = [0, 3396, 3397, 4943, 5829, 5830, 7000]
    df = spark.createDataFrame([(float(v),) for v in vols], ["traffic_volume"])
    got = [int(r[0]) for r in df.select(level_expr("traffic_volume", TH)).collect()]
    assert got == [level_of(v, TH) for v in vols]


@pytest.mark.spark
def test_class_weights_are_balanced(spark):
    from trafficflow.congestion import with_class_weights

    df = spark.createDataFrame([(0.0,)] * 6 + [(1.0,)] * 2, ["level"])
    w = {r["level"]: r["w"] for r in with_class_weights(df).distinct().collect()}
    # n / (k * n_c): 8 / (2*6) and 8 / (2*2)
    assert w[0.0] == pytest.approx(8 / 12)
    assert w[1.0] == pytest.approx(2.0)


@pytest.mark.spark
def test_zscore_against_profile(spark):
    from trafficflow.congestion import build_profile, with_zscore

    keys = ["dayofweek", "hour", "is_holiday", "traffic_volume"]
    train = spark.createDataFrame([(2, 8, 0, 5000), (2, 8, 0, 6000), (2, 8, 0, 7000)], keys)
    obs = spark.createDataFrame([(2, 8, 0, 2000), (3, 8, 0, 100)], keys)
    rows = {r["dayofweek"]: r for r in with_zscore(obs, build_profile(train)).collect()}
    assert rows[2]["z"] == pytest.approx((2000 - 6000) / 1000)  # sample std of 5k/6k/7k = 1000
    assert rows[3]["z"] is None                                  # no profile -> no score
