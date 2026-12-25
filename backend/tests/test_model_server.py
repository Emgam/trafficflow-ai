"""Row conversion between the database and the Spark model server.

A PostgreSQL boolean `is_holiday` made the real model server fail (Spark's IntegerType
rejects bool); the FakeServer used by the API tests could not catch it."""
import shutil
from datetime import date, datetime, timedelta

import pytest

from app.services.model_server import HIST_COLS, spark_rows


def _db_row(ts: datetime) -> dict:
    # Types as SQLAlchemy returns them from PostgreSQL
    return {"ts": ts, "date": ts.date(), "traffic_volume": 4200, "temp_c": 12, "rain_1h": 0, "snow_1h": None,
            "clouds_all": 40, "weather_main": "Clouds", "weather_description": "scattered clouds",
            "is_holiday": False, "holiday_name": None}


def test_rows_follow_the_clean_schema_types():
    t0 = datetime(2017, 10, 5, 7)
    rows = spark_rows([_db_row(t0)], t0 + timedelta(hours=1), target_is_holiday=True)
    assert len(rows) == 2 and all(len(r) == len(HIST_COLS) for r in rows)
    hist = dict(zip(HIST_COLS, rows[0], strict=True))
    assert hist["is_holiday"] == 0 and type(hist["is_holiday"]) is int
    assert type(hist["temp_c"]) is float and type(hist["rain_1h"]) is float and hist["snow_1h"] is None
    target = dict(zip(HIST_COLS, rows[1], strict=True))
    assert target["ts"] == datetime(2017, 10, 5, 8) and target["date"] == date(2017, 10, 5)
    assert target["is_holiday"] == 1 and target["traffic_volume"] is None


@pytest.mark.skipif(shutil.which("java") is None, reason="needs Java")
def test_spark_accepts_the_rows():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from trafficflow.io import CLEAN_SCHEMA_DDL

    spark = SparkSession.builder.master("local[1]").appName("rows-test").getOrCreate()
    t0 = datetime(2017, 10, 5, 7)
    df = spark.createDataFrame(spark_rows([_db_row(t0)], t0 + timedelta(hours=1), False), CLEAN_SCHEMA_DDL)
    assert df.count() == 2 and df.columns == HIST_COLS
