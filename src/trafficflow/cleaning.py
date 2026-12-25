"""Cleaning of raw observations (identical in batch and streaming)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CLEAN_COLUMNS = ["ts", "date", "traffic_volume", "temp_c", "rain_1h", "snow_1h",
                 "clouds_all", "weather_main", "weather_description",
                 "is_holiday", "holiday_name"]

MIN_VALID_TEMP_K = 200.0   # 0 K readings are sensor errors
MAX_VALID_RAIN_MM = 100.0  # one 9,831 mm/h reading is physically impossible


def weather_severity(col: str = "weather_main"):
    """Ranking used to keep one row per hour: storms > snow > rain > fog > clouds > clear."""
    c = F.col(col)
    return (F.when(c.isin("Thunderstorm", "Squall"), 6)
            .when(c == "Snow", 5)
            .when(c.isin("Rain", "Drizzle"), 4)
            .when(c.isin("Fog", "Mist", "Haze", "Smoke"), 3)
            .when(c == "Clouds", 2)
            .otherwise(1))


def dedupe_hours(df: DataFrame) -> DataFrame:
    """One row per timestamp. The raw data has one row per observed weather
    condition; all rows of an hour share the same traffic_volume (verified on
    the full CSV), so only the weather fields depend on which row is kept."""
    w = Window.partitionBy("ts").orderBy(F.desc("_sev"))
    return (df.filter(F.col("ts").isNotNull() & F.col("traffic_volume").isNotNull())
              .withColumn("_sev", weather_severity())
              .withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn", "_sev"))


def clean(df: DataFrame) -> DataFrame:
    """Cleaning rules justified in the report (Préparation section):

    1. Duplicate timestamps -> keep the most severe weather row (dedupe_hours).
    2. Temperature at 0 K -> missing, imputed with the mean of the same month.
       NB: the mean is computed on `df` itself (whole dataset in batch, the
       micro-batch in streaming). Impact measured in the audit: 10 rows, 2014.
    3. rain_1h > 100 mm/h -> 0 (isolated outlier).
    4. holiday is only filled at midnight -> propagated to the whole day.
       "None"/NULL -> not a holiday.
    """
    df = dedupe_hours(df)

    df = df.withColumn("temp", F.when(F.col("temp") < MIN_VALID_TEMP_K, None).otherwise(F.col("temp")))
    df = df.withColumn("month", F.month("ts"))
    month_mean = df.groupBy("month").agg(F.avg("temp").alias("_tm"))
    df = (df.join(month_mean, "month", "left")
            .withColumn("temp", F.coalesce("temp", "_tm")).drop("_tm"))

    df = df.withColumn("rain_1h", F.when(F.col("rain_1h") > MAX_VALID_RAIN_MM, 0.0)
                       .otherwise(F.col("rain_1h")))

    df = df.withColumn("date", F.to_date("ts"))
    df = df.withColumn("_hol", F.when(
        F.col("holiday").isNull() | (F.col("holiday") == "None"), None
    ).otherwise(F.col("holiday")))
    day_hol = df.groupBy("date").agg(F.max("_hol").alias("holiday_name"))
    df = (df.drop("holiday").join(day_hol, "date", "left").drop("_hol")
            .withColumn("is_holiday", F.col("holiday_name").isNotNull().cast("int")))

    df = df.withColumn("temp_c", F.round(F.col("temp") - 273.15, 2))
    return df.select(*CLEAN_COLUMNS).orderBy("ts")
