"""Shared fixtures. Spark tests are skipped (not failed) when no JVM or pyspark
is available, so the pure-Python tests still run on any machine / CI runner."""
import os
import shutil
import sys

import pytest


def _java_available() -> bool:
    home = os.environ.get("JAVA_HOME")
    if home:
        exe = os.path.join(home, "bin", "java.exe" if os.name == "nt" else "java")
        if os.path.exists(exe):
            return True
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not _java_available():
        pytest.skip("Java 17/21 not found (JAVA_HOME / PATH): Spark tests skipped")
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    session = (SparkSession.builder.master("local[1]").appName("tests")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC")  # same as common.get_spark
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def synthetic_raw_rows(days: int = 21, start: str = "2016-02-01"):
    """Hourly raw rows (RAW_SCHEMA order) with a weekday double-peak pattern,
    deterministic, plus one duplicated hour (two weather rows, same volume)
    as in the real dataset."""
    from datetime import datetime, timedelta

    t0 = datetime.fromisoformat(start)
    rows = []
    for i in range(days * 24):
        t = t0 + timedelta(hours=i)
        peak = 1 if t.hour in (7, 8, 16, 17) else 0
        weekend = t.weekday() >= 5
        vol = 800 + 40 * t.hour + (0 if weekend else 4500 * peak) + (i % 5) * 20
        rows.append(("None", 275.0, 0.0, 0.0, 40, "Clouds", "clouds", t.strftime("%Y-%m-%d %H:%M:%S"), int(vol)))
    dup = rows[30]
    rows.append(dup[:5] + ("Rain", "rain") + dup[7:])
    return rows


@pytest.fixture(scope="session")
def synthetic_features(spark):
    from trafficflow.cleaning import clean
    from trafficflow.features import build_features
    from trafficflow.io import RAW_SCHEMA, with_event_time

    raw = with_event_time(spark.createDataFrame(synthetic_raw_rows(), RAW_SCHEMA))
    return build_features(clean(raw)).cache()
