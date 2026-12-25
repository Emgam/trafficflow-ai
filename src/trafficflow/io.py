"""Reading the raw dataset and the pipeline's JSON / artifact files."""
import json
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from .config import DATA_DIR, MET_DIR, RAW_CSV
from .errors import DataNotFoundError, MissingArtifactError

# Explicit schema (inference is slow and sometimes wrong)
RAW_SCHEMA = StructType([
    StructField("holiday", StringType()),
    StructField("temp", DoubleType()),            # Kelvin
    StructField("rain_1h", DoubleType()),         # mm over the hour
    StructField("snow_1h", DoubleType()),         # mm over the hour
    StructField("clouds_all", IntegerType()),     # % cloud cover
    StructField("weather_main", StringType()),
    StructField("weather_description", StringType()),
    StructField("date_time", StringType()),
    StructField("traffic_volume", IntegerType()),  # vehicles / hour (westbound)
])
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"

# Schema of cleaned observations (cleaning.CLEAN_COLUMNS), e.g. rows coming back from the database
CLEAN_SCHEMA_DDL = ("ts timestamp, date date, traffic_volume int, temp_c double, rain_1h double, "
                    "snow_1h double, clouds_all int, weather_main string, weather_description string, "
                    "is_holiday int, holiday_name string")


def with_event_time(df: DataFrame) -> DataFrame:
    """Parse date_time into the `ts` event-time column (batch and streaming)."""
    return df.withColumn("ts", F.to_timestamp("date_time", TS_FORMAT))


def load_raw(spark: SparkSession, path: str = RAW_CSV) -> DataFrame:
    if not os.path.exists(path):
        raise DataNotFoundError(
            f"Fichier de données introuvable :\n    {path}\n"
            "Télécharger le dataset UCI 492 "
            "(https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume),\n"
            "décompresser Metro_Interstate_Traffic_Volume.csv.gz et placer le fichier .csv "
            f"dans le dossier :\n    {DATA_DIR}")
    return with_event_time(spark.read.option("header", True).schema(RAW_SCHEMA).csv(path))


def require(path: str, step: str) -> None:
    """Fail with a clear message if a previous pipeline step was not run."""
    if not os.path.exists(path):
        raise MissingArtifactError(
            f"{path} est introuvable.\n"
            f"Exécuter d'abord : python src/{step} (et vérifier qu'il se termine sans erreur).")


def save_json(obj, name: str, directory: str = MET_DIR) -> str:
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False, default=str)
    return path


def load_json(name: str, directory: str = MET_DIR):
    path = os.path.join(directory, name)
    if not os.path.exists(path):
        raise MissingArtifactError(f"{path} est introuvable.")
    with open(path, encoding="utf-8") as f:
        return json.load(f)
