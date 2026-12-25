"""SparkSession creation (one per process; never per request)."""
import os
import sys
import time

from pyspark.sql import SparkSession

from .config import ROOT
from .errors import EnvironmentSetupError


def setup_windows_hadoop() -> None:
    """On Windows, Spark (Hadoop) needs winutils.exe and hadoop.dll to write files
    (Parquet, streaming checkpoints). Uses HADOOP_HOME if valid, else the project's
    hadoop/ folder filled by setup_windows.ps1."""
    if os.name != "nt":
        return
    home = os.environ.get("HADOOP_HOME")
    if not (home and os.path.exists(os.path.join(home, "bin", "winutils.exe"))):
        local = os.path.join(ROOT, "hadoop")
        if not os.path.exists(os.path.join(local, "bin", "winutils.exe")):
            raise EnvironmentSetupError(
                "Windows : winutils.exe introuvable (HADOOP_HOME non défini).\n"
                "Spark ne peut pas écrire de fichiers sans lui. Solution :\n"
                "    powershell -ExecutionPolicy Bypass -File setup_windows.ps1\n"
                "puis relancer. (Voir la section Windows du README.)")
        home = local
    os.environ["HADOOP_HOME"] = home
    bin_dir = os.path.join(home, "bin")
    # hadoop.dll must be found by the JVM (java.library.path = PATH on Windows)
    if bin_dir.lower() not in os.environ.get("PATH", "").lower():
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def force_utc_driver() -> None:
    """PySpark's collect()/first() convert TimestampType to the Python process's
    LOCAL time zone, whatever spark.sql.session.timeZone says (audit item R8).
    Pin the driver to UTC so collected timestamps equal the dataset's values.
    On Windows time.tzset() does not exist: run_all.ps1 sets TZ before Python starts."""
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()


def get_spark(app_name: str = "TrafficPrediction", shuffle_partitions: int = 8) -> SparkSession:
    """Local SparkSession (local[*]) by default; set SPARK_MASTER for a cluster.
    Session and driver time zones are UTC: the dataset's naive local timestamps
    are kept as-is (see docs/PROJECT_AUDIT.md, R7/R8)."""
    force_utc_driver()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    setup_windows_hadoop()
    spark = (SparkSession.builder
             .appName(app_name)
             .master(os.environ.get("SPARK_MASTER", "local[*]"))
             .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
