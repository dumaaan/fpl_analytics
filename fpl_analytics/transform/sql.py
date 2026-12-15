"""Run SQL over pandas frames, for the transforms that are plain aggregations."""

import duckdb
import pandas as pd


def query(sql: str, **frames: pd.DataFrame) -> pd.DataFrame:
    """Run `sql` on a private in-memory DuckDB, with each frame as a table of its keyword name."""
    with duckdb.connect() as conn:
        conn.execute("SET TimeZone = 'UTC'")
        for name, frame in frames.items():
            conn.register(name, frame)
        return conn.execute(sql).fetchdf()
