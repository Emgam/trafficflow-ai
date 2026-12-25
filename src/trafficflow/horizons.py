"""Direct multi-horizon forecasting features.

For a target hour t and horizon h, the forecast is issued at the origin t - h,
so only information available at t - h may be used:
  - calendar features of t (known in advance, holidays included);
  - volumes at t-h, t-h-1, t-h-2 (and their mean / last variation);
  - volume at t-24 when h < 24 (for h = 24 it IS the origin volume), and at t-168;
  - weather OBSERVED AT THE ORIGIN (o_*), not at t: there is no weather
    forecast in the dataset, and using the observed weather of t would leak
    future information (scenarios A/B of 02_prediction.py do that knowingly).

One model per horizon (direct strategy) avoids compounding errors of a
recursive h+1 model and keeps every horizon individually evaluable.
"""
from typing import TYPE_CHECKING, List

if TYPE_CHECKING:  # the column definitions stay importable without pyspark (API, tests)
    from pyspark.sql import DataFrame

HORIZONS = [1, 3, 6, 24]
TARGET_CALENDAR = ["hour", "dayofweek", "month", "is_weekend", "is_holiday", "is_rush",
                   "hour_sin", "hour_cos", "month_sin", "month_cos"]
ORIGIN_WEATHER_NUM = ["o_temp_c", "o_rain_1h", "o_snow_1h", "o_clouds_all"]
ORIGIN_WEATHER_CAT = "o_weather_main"
_WEATHER_SRC = ["temp_c", "rain_1h", "snow_1h", "clouds_all", "weather_main"]


def lag_columns(h: int) -> List[str]:
    cols = ["y_origin", "y_origin_1", "y_origin_2", "roll3_origin", "delta_origin"]
    if h < 24:
        cols.append("lag_24h")
    return cols + ["lag_168h"]


def feature_columns(h: int) -> List[str]:
    """Numeric features of the horizon-h model (plus the categorical o_weather_main)."""
    if h < 1:
        raise ValueError("horizon must be >= 1 hour")
    return TARGET_CALENDAR + ORIGIN_WEATHER_NUM + lag_columns(h)


def add_horizon_features(cal: "DataFrame", h: int) -> "DataFrame":
    """`cal`: cleaned observations with calendar features (one row per hour).
    Joins are on exact shifted timestamps, so gaps never shift a lag."""
    from pyspark.sql import functions as F

    if h < 1:
        raise ValueError("horizon must be >= 1 hour")
    base = cal.select(F.col("ts").alias("_ts"), F.col("traffic_volume").alias("_v"), *_WEATHER_SRC)

    def shifted(hours: int, value_cols):
        return base.select((F.col("_ts") + F.expr(f"INTERVAL {hours} HOURS")).alias("ts"), *value_cols)

    out = cal.drop(*[c for c in cal.columns if c.startswith(("lag_", "roll3", "delta"))])
    origin = shifted(h, [F.col("_v").alias("y_origin")] + [F.col(c).alias("o_" + c) for c in _WEATHER_SRC])
    out = out.join(origin, "ts", "left")
    out = out.join(shifted(h + 1, [F.col("_v").alias("y_origin_1")]), "ts", "left")
    out = out.join(shifted(h + 2, [F.col("_v").alias("y_origin_2")]), "ts", "left")
    if h < 24:
        out = out.join(shifted(24, [F.col("_v").alias("lag_24h")]), "ts", "left")
    out = out.join(shifted(168, [F.col("_v").alias("lag_168h")]), "ts", "left")
    return (out.withColumn("roll3_origin", (F.col("y_origin") + F.col("y_origin_1") + F.col("y_origin_2")) / 3)
               .withColumn("delta_origin", F.col("y_origin") - F.col("y_origin_1"))
               .withColumn("o_weather_main", F.coalesce("o_weather_main", F.lit("Clouds")))
               .withColumn("horizon_h", F.lit(h)))


def baseline_columns(h: int) -> dict:
    """{prediction column: lag column} for the persistence baselines valid at horizon h."""
    cols = {"pred_persistance": "y_origin", "pred_h168": "lag_168h"}
    cols["pred_h24"] = "lag_24h" if h < 24 else "y_origin"
    return cols
