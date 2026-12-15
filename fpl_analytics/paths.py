"""Where the project keeps its files. All of data/ is gitignored."""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
# Every API response, kept for good (see storage.py and archive.py). FPL_RAW_DIR moves it.
RAW_DIR = Path(os.environ.get("FPL_RAW_DIR") or DATA_DIR / "raw")
# Held for the whole pipeline run, so two runs never write the same files.
PIPELINE_LOCK_PATH = DATA_DIR / ".pipeline.lock"
# Third-party datasets, e.g. past seasons for the backtest.
EXTERNAL_DIR = DATA_DIR / "external"
BACKTEST_DIR = DATA_DIR / "backtest"
DB_PATH = DATA_DIR / "fpl.duckdb"
