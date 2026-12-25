"""
Backward-compatibility shim: the code of this module moved to the `trafficflow`
package (src/trafficflow/). New code should import from there directly.

Differences from the original module: importing no longer creates folders or
reconfigures stdout, and missing files raise trafficflow.errors exceptions
instead of calling sys.exit().
"""
from trafficflow.cleaning import clean  # noqa: F401
from trafficflow.config import (  # noqa: F401
    CLEAN_PARQUET,
    DATA_DIR,
    FEATURES_PARQUET,
    FIG_DIR,
    LEVEL_NAMES,
    MET_DIR,
    MODEL_DIR,
    OUT_DIR,
    RAW_CSV,
    ROOT,
    TRAIN_END,
    VALID_START,
    WEATHER_CATEGORIES,
)
from trafficflow.features import LAG_COLS, LAGS, NUM_BASE, add_calendar_features, add_lag_features  # noqa: F401
from trafficflow.io import RAW_SCHEMA, load_json, load_raw, require, save_json  # noqa: F401
from trafficflow.spark import get_spark  # noqa: F401
