"""Feature engineering: calendar features and gap-aware lag features."""
import math

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LAGS = {"lag_1h": 1, "lag_24h": 24, "lag_168h": 168}
LAG_COLS = list(LAGS) + ["roll3_mean", "delta_1h"]
NUM_BASE = ["temp_c", "rain_1h", "snow_1h", "clouds_all", "hour", "dayofweek",
            "month", "is_weekend", "is_holiday", "is_rush",
            "hour_sin", "hour_cos", "month_sin", "month_cos"]
# Features of the two forecasting scenarios
FEATURES_A = NUM_BASE                 # calendar + weather
FEATURES_B = NUM_BASE + LAG_COLS      # + recent history
CATEGORICAL = ["weather_main"]
# Hours needed before a timestamp so that every lag can be computed
HISTORY_HOURS = max(LAGS.values()) + 2


def add_calendar_features(df: DataFrame) -> DataFrame:
    """Calendar features (usable in batch AND streaming). dayofweek: 1=Sunday ... 7=Saturday."""
    two_pi = 2 * math.pi
    return (df
            .withColumn("hour", F.hour("ts"))
            .withColumn("dayofweek", F.dayofweek("ts"))
            .withColumn("month", F.month("ts"))
            .withColumn("year", F.year("ts"))
            .withColumn("is_weekend", F.col("dayofweek").isin(1, 7).cast("int"))
            .withColumn("hour_sin", F.sin(two_pi * F.col("hour") / 24))
            .withColumn("hour_cos", F.cos(two_pi * F.col("hour") / 24))
            .withColumn("month_sin", F.sin(two_pi * F.col("month") / 12))
            .withColumn("month_cos", F.cos(two_pi * F.col("month") / 12))
            # Weekday rush hours observed in the EDA
            .withColumn("is_rush", (((F.col("hour").between(6, 8)) | (F.col("hour").between(15, 17)))
                                    & (F.col("is_weekend") == 0)
                                    & (F.col("is_holiday") == 0)).cast("int"))
            .withColumn("weather_main", F.coalesce("weather_main", F.lit("Clouds"))))


def add_lag_features(df: DataFrame) -> DataFrame:
    """Past volumes (h-1, h-24, h-168) by self-join on the shifted timestamp.
    Unlike F.lag(), the join respects gaps in the series (missing hours, the
    2014-2015 gap): a lag is only filled if that exact hour exists."""
    base = df.select(F.col("ts").alias("_ts"), F.col("traffic_volume").alias("_v"))

    def shifted(hours: int, name: str) -> DataFrame:
        return base.select((F.col("_ts") + F.expr(f"INTERVAL {hours} HOURS")).alias("ts"),
                           F.col("_v").alias(name))

    for name, h in LAGS.items():
        df = df.join(shifted(h, name), "ts", "left")
    # mean of the last 3 hours (h-1, h-2, h-3) and last variation
    for h in (2, 3):
        df = df.join(shifted(h, f"_l{h}"), "ts", "left")
    return (df.withColumn("roll3_mean", (F.col("lag_1h") + F.col("_l2") + F.col("_l3")) / 3)
              .withColumn("delta_1h", F.col("lag_1h") - F.col("_l2"))
              .drop("_l2", "_l3"))


def build_features(clean_df: DataFrame) -> DataFrame:
    return add_lag_features(add_calendar_features(clean_df))
