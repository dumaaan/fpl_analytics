from pathlib import Path

import duckdb
import pandas as pd

from fpl_analytics import contract
from fpl_analytics.config import DATA_DIR, DB_PATH

REFRESH_LOG = "data_refresh_log"


def get_connection(path: Path = DB_PATH, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(path), read_only=read_only)


def create_refresh_log(conn: duckdb.DuckDBPyConnection, old_db_path: Path) -> dict | None:
    """Create data_refresh_log from the contract and copy in the rows of the
    previous database file, if there is one. Columns that an older log lacks
    stay empty. Returns the previous database's newest successful run as a
    dict, or None. A previous file that cannot be read is an error: a silent
    skip would lose the run history and the row-count check."""
    contract.create_table(conn, REFRESH_LOG)
    if not old_db_path.exists():
        return None
    conn.execute("ATTACH ? AS previous (READ_ONLY)", [str(old_db_path)])
    try:
        exists = conn.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_catalog = 'previous' AND table_name = ?", [REFRESH_LOG]
        ).fetchone()[0]
        if exists:
            conn.execute(f"INSERT INTO {REFRESH_LOG} BY NAME SELECT * FROM previous.{REFRESH_LOG}")
    finally:
        conn.execute("DETACH previous")
    return last_successful_run(conn)


def last_successful_run(conn: duckdb.DuckDBPyConnection) -> dict | None:
    df = conn.execute(
        f"SELECT * FROM {REFRESH_LOG} WHERE status = 'success' ORDER BY refreshed_at DESC LIMIT 1"
    ).fetchdf()
    if df.empty:
        return None
    return {k: (None if pd.isna(v) else v) for k, v in df.iloc[0].items()}


def append_refresh_log(conn: duckdb.DuckDBPyConnection, row: dict) -> None:
    contract.conform(REFRESH_LOG, pd.DataFrame([row]))
    names = [name for name, _ in contract.columns(REFRESH_LOG)]
    placeholders = ", ".join("?" for _ in names)
    conn.execute(f"INSERT INTO {REFRESH_LOG} ({', '.join(names)}) VALUES ({placeholders})",
                 [row[name] for name in names])
