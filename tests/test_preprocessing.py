"""Spark tests for src/common.py cleaning and feature engineering.
They pin down the behaviour of the existing pipeline before the Phase 2 refactor."""
from datetime import datetime

import pytest

pytestmark = pytest.mark.spark


def _raw(spark, rows):
    from pyspark.sql import functions as F

    from trafficflow.io import RAW_SCHEMA

    df = spark.createDataFrame(rows, RAW_SCHEMA)
    return df.withColumn("ts", F.to_timestamp("date_time", "yyyy-MM-dd HH:mm:ss"))


def _row(dt, volume, weather="Clear", temp=280.0, rain=0.0, holiday="None"):
    # column order = RAW_SCHEMA
    return (holiday, temp, rain, 0.0, 10, weather, weather.lower(), dt, volume)


def test_duplicate_hours_keep_most_severe_weather(spark):
    from trafficflow.cleaning import clean

    out = clean(_raw(spark, [
        _row("2016-01-04 08:00:00", 5000, "Clouds"),
        _row("2016-01-04 08:00:00", 5000, "Snow"),
        _row("2016-01-04 08:00:00", 5000, "Mist"),
    ])).collect()
    assert len(out) == 1
    assert out[0]["weather_main"] == "Snow"


def test_zero_kelvin_imputed_with_monthly_mean_and_rain_outlier_zeroed(spark):
    from trafficflow.cleaning import clean

    out = {r["ts"].hour: r for r in clean(_raw(spark, [
        _row("2016-01-04 08:00:00", 5000, temp=270.0),
        _row("2016-01-04 09:00:00", 4000, temp=0.0, rain=9831.3),
        _row("2016-01-04 10:00:00", 3000, temp=280.0),
    ])).collect()}
    assert out[9]["temp_c"] == pytest.approx(275.0 - 273.15, abs=0.01)
    assert out[9]["rain_1h"] == 0.0


def test_holiday_propagated_to_whole_day(spark):
    from trafficflow.cleaning import clean

    out = clean(_raw(spark, [
        _row("2016-12-25 00:00:00", 800, holiday="Christmas Day"),
        _row("2016-12-25 15:00:00", 2000),
        _row("2016-12-26 15:00:00", 4000),
    ])).collect()
    by_day = {(r["ts"].day, r["ts"].hour): r for r in out}
    assert by_day[(25, 15)]["is_holiday"] == 1
    assert by_day[(25, 15)]["holiday_name"] == "Christmas Day"
    assert by_day[(26, 15)]["is_holiday"] == 0


def test_lag_features_respect_gaps(spark):
    """A lag is only filled if the exact past hour exists (no silent shift across gaps)."""
    from trafficflow.cleaning import clean
    from trafficflow.features import add_calendar_features, add_lag_features

    rows = [_row(f"2016-03-07 {h:02d}:00:00", 1000 + h) for h in (5, 6, 7, 9)]  # 08:00 missing
    feat = add_lag_features(add_calendar_features(clean(_raw(spark, rows))))
    r = {x["ts"].hour: x for x in feat.collect()}
    assert r[7]["lag_1h"] == 1006
    assert r[7]["roll3_mean"] is None          # needs 04:00, absent
    assert r[9]["lag_1h"] is None              # 08:00 missing -> no lag
    assert r[7]["delta_1h"] == 1006 - 1005


def test_calendar_features(spark):
    from trafficflow.cleaning import clean
    from trafficflow.features import add_calendar_features

    feat = add_calendar_features(clean(_raw(spark, [
        _row("2016-03-07 07:00:00", 6000),   # Monday rush hour
        _row("2016-03-12 07:00:00", 1500),   # Saturday
    ])))
    r = {x["ts"].day: x for x in feat.collect()}
    assert r[7]["dayofweek"] == 2 and r[7]["is_weekend"] == 0 and r[7]["is_rush"] == 1
    assert r[12]["dayofweek"] == 7 and r[12]["is_weekend"] == 1 and r[12]["is_rush"] == 0
    assert datetime(2016, 3, 7, 7) == r[7]["ts"]
