"""The table contract: the columns and types of every table the pipeline writes.

`schema.json` holds the contract. The pipeline creates each table from it, with
explicit types, so a column type never depends on what pandas infers from one
day's data (a column of only nulls, an integer column that gets one NaN). A
DataFrame with a column more or a column less stops the run before the
database is replaced.

The contract version goes into the `_meta` table of each database. The
dashboard compares it with its own version to find a database built by older
code.
"""

import json
from functools import lru_cache
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.json"
META_TABLE = "_meta"

_INTEGER_TYPES = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"}


class SchemaError(RuntimeError):
    """A DataFrame does not match the contract. This is a code error, so a retry cannot fix it."""


@lru_cache(maxsize=1)
def _contract() -> dict:
    return json.loads(SCHEMA_PATH.read_text())


def schema_version() -> int:
    return int(_contract()["version"])


def table_names() -> list[str]:
    return list(_contract()["tables"])


def view_names() -> list[str]:
    return list(_contract().get("views", {}))


def columns(table: str) -> list[tuple[str, str]]:
    """The columns of a table or a view."""
    entry = _contract()["tables"].get(table) or _contract()["views"][table]
    return [(name, sql_type) for name, sql_type in entry["columns"]]


def primary_key(table: str) -> list[str]:
    return list(_contract()["tables"][table]["primary_key"])


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def create_table(conn: duckdb.DuckDBPyConnection, table: str) -> None:
    """Create an empty table with the contract's columns and types."""
    body = ", ".join(f"{_quote(name)} {sql_type}" for name, sql_type in columns(table))
    conn.execute(f"CREATE TABLE {_quote(table)} ({body})")


def conform(table: str, df: pd.DataFrame) -> None:
    """Raise SchemaError if `df` does not have exactly the contract's columns,
    or if an integer column holds a value with a fraction (a cast would round it)."""
    expected = [name for name, _ in columns(table)]
    missing = [c for c in expected if c not in df.columns]
    extra = [c for c in df.columns if c not in expected]
    duplicated = sorted({c for c in df.columns if list(df.columns).count(c) > 1})
    problems = []
    if missing:
        problems.append(f"missing columns {missing}")
    if extra:
        problems.append(f"columns not in the contract {extra}")
    if duplicated:
        problems.append(f"duplicate columns {duplicated}")
    for name, sql_type in columns(table):
        if sql_type in _INTEGER_TYPES and name in df.columns and pd.api.types.is_float_dtype(df[name]):
            values = df[name].dropna().to_numpy()
            if not np.all(np.mod(values, 1) == 0):
                problems.append(f"{name} is {sql_type} in the contract but has values with a fraction")
    if problems:
        raise SchemaError(
            f"{table} does not match fpl_analytics/schema.json: " + "; ".join(problems)
            + ". If the change is intended, update schema.json and add 1 to its version."
        )


def load_table(conn: duckdb.DuckDBPyConnection, table: str, df: pd.DataFrame) -> None:
    """Create `table` from the contract and fill it from `df`, casting every column."""
    conform(table, df)
    create_table(conn, table)
    view = f"_incoming_{table}"
    conn.register(view, df)
    try:
        select = ", ".join(f"CAST({_quote(name)} AS {sql_type})" for name, sql_type in columns(table))
        conn.execute(f"INSERT INTO {_quote(table)} SELECT {select} FROM {_quote(view)}")
    finally:
        conn.unregister(view)


def write_meta(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(f"CREATE OR REPLACE TABLE {META_TABLE} (key VARCHAR PRIMARY KEY, value VARCHAR)")
    conn.execute(f"INSERT INTO {META_TABLE} VALUES ('schema_version', ?)", [str(schema_version())])


def read_schema_version(conn: duckdb.DuckDBPyConnection) -> int:
    """The contract version a database was built with; 0 for a database from before the contract."""
    try:
        row = conn.execute(f"SELECT value FROM {META_TABLE} WHERE key = 'schema_version'").fetchone()
    except duckdb.CatalogException:
        return 0
    return int(row[0]) if row else 0


def check_database(conn: duckdb.DuckDBPyConnection) -> None:
    """Raise SchemaError if any table or view in the database differs from the contract."""
    rows = conn.execute(
        "SELECT table_name, column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'main' ORDER BY table_name, ordinal_position"
    ).fetchall()
    actual: dict[str, list[tuple[str, str]]] = {}
    for table, name, sql_type in rows:
        actual.setdefault(table, []).append((name, sql_type))
    problems = []
    for table in table_names() + view_names():
        if actual.get(table) != columns(table):
            problems.append(f"{table}: expected {columns(table)}, found {actual.get(table)}")
    if problems:
        raise SchemaError("The built database does not match the contract: " + " | ".join(problems))
