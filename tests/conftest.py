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
