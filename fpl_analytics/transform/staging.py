"""Staging: typed tables built in DuckDB, straight from one raw run's files.

Every staging table has the columns and types of its entry in schema.json.
Each column is read from the JSON field of the same name and cast to the
contract type, unless EXPRESSIONS gives another SQL expression. A field the
API stops sending becomes NULL, except the fields in REQUIRED_FIELDS: their
absence stops the run.

Numbers that FPL sends as strings ("form": "5.0") become DOUBLE, and an
unreadable one becomes 0. Every table carries the season, so tables from
different seasons can be stacked later. Player and team ids change every
season; `code` (and `player_code` in past seasons) does not.
"""

import duckdb
import pandas as pd

from fpl_analytics import contract
from fpl_analytics.config import POSITION_BY_ELEMENT_TYPE
from fpl_analytics.storage import BOOTSTRAP, ELEMENT_SUMMARY, FIXTURES, RawRun

STAGING_TABLES = [
    "stg_teams", "stg_events", "stg_fixtures", "stg_players",
    "stg_player_gameweeks", "stg_player_past_seasons", "stg_scoring_rules",
]

# Fields sent as strings that hold numbers. Unreadable values become 0, as before.
NUMERIC_STRINGS = {
    "points_per_game", "influence", "creativity", "threat", "ict_index", "expected_goals", "expected_assists",
    "expected_goal_involvements", "expected_goals_conceded", "selected_by_percent", "form", "value_form",
    "value_season", "ep_next", "ep_this",
}
# Optional numeric fields: unreadable or missing values stay NULL.
LENIENT_NUMBERS = {
    "expected_goals_per_90", "expected_assists_per_90", "expected_goal_involvements_per_90",
    "expected_goals_conceded_per_90", "saves_per_90", "goals_conceded_per_90", "price_change_percent",
    "penalties_order", "corners_and_indirect_freekicks_order", "direct_freekicks_order",
    "chance_of_playing_next_round", "chance_of_playing_this_round",
}

_POSITION_CASE = "CASE CAST(r->>'element_type' AS BIGINT) " + " ".join(
    f"WHEN {k} THEN '{v}'" for k, v in POSITION_BY_ELEMENT_TYPE.items()
) + " ELSE 'Unknown' END"


def _chips(name: str) -> str:
    return (f"COALESCE(CAST(list_filter(CAST(r->'chip_plays' AS JSON[]), lambda c: c->>'chip_name' = '{name}')[1]"
            f"->>'num_played' AS BIGINT), 0)")


_TONIGHT = "list_filter(CAST(r->'price_change_projections' AS JSON[]), lambda p: CAST(p->>'offset' AS BIGINT) = 0)[1]"

EXPRESSIONS = {
    "stg_events": {f"chip_{c}": _chips(c) for c in ["wildcard", "freehit", "bboost", "3xc"]},
    "stg_players": {
        "position": _POSITION_CASE,
        "news": "COALESCE(r->>'news', '')",
        "price_change_tonight_pct": f"TRY_CAST({_TONIGHT}->>'projected_percent' AS DOUBLE)",
        "price_change_likelihood": f"TRY_CAST({_TONIGHT}->>'likelihood' AS DOUBLE)",
    },
    "stg_player_gameweeks": {
        "fixture_id": "r->>'fixture'",
        "opponent_team_id": "r->>'opponent_team'",
        "price": "CAST(r->>'value' AS DOUBLE) / 10.0",
    },
    "stg_player_past_seasons": {"player_code": "r->>'element_code'"},
}

# The fields each source must send. Without them the run stops (DataCheckError).
REQUIRED_FIELDS = {
    "stg_teams": ["id", "code", "name", "short_name"],
    "stg_events": ["id", "deadline_time", "finished", "is_next"],
    "stg_fixtures": ["id", "event", "team_h", "team_a", "kickoff_time", "finished"],
    "stg_players": ["id", "code", "web_name", "team", "element_type", "now_cost", "total_points", "minutes",
                    "status"],
    "stg_player_gameweeks": ["element", "fixture", "round", "was_home", "minutes", "total_points", "value"],
}

# Each table's rows: one JSON value `r` per row, plus `player_id` for the player files.
SOURCES = {
    "stg_teams": "SELECT unnest(CAST(j->'teams' AS JSON[])) AS r FROM raw_bootstrap",
    "stg_events": "SELECT unnest(CAST(j->'events' AS JSON[])) AS r FROM raw_bootstrap",
    "stg_fixtures": "SELECT json AS r FROM raw_fixtures",
    "stg_players": "SELECT unnest(CAST(j->'elements' AS JSON[])) AS r FROM raw_bootstrap",
    "stg_player_gameweeks": "SELECT pid AS player_id, unnest(CAST(j->'response'->'history' AS JSON[])) AS r "
                            "FROM raw_summaries",
    "stg_player_past_seasons": "SELECT pid AS player_id, unnest(CAST(coalesce(j->'response'->'history_past', "
                               "'[]') AS JSON[])) AS r FROM raw_summaries",
}
ORDER_BY = {
    "stg_player_gameweeks": "player_id, round, kickoff_time, fixture_id",
    "stg_player_past_seasons": "player_code, season_name",
}

_SCORING_SQL = """
WITH scoring AS (SELECT j->'game_config'->'scoring' AS s FROM raw_bootstrap),
rules AS (SELECT unnest(json_keys(s)) AS rule, s FROM scoring),
valued AS (SELECT rule, json_extract(s, '$."' || rule || '"') AS v FROM rules)
SELECT $season AS season, rule, 'ALL' AS position, CAST(v AS DOUBLE) AS points
FROM valued WHERE json_type(v) IN ('BIGINT', 'UBIGINT', 'DOUBLE')
UNION ALL
SELECT $season, rule, position, CAST(json_extract(v, '$."' || position || '"') AS DOUBLE)
FROM (SELECT rule, v, unnest(json_keys(v)) AS position FROM valued WHERE json_type(v) = 'OBJECT')
ORDER BY rule, position
"""


def _column_expression(table: str, name: str, sql_type: str) -> str:
    if name == "season":
        return "$season"
    if name == "player_id" and table in ("stg_player_gameweeks", "stg_player_past_seasons"):
        return "player_id"
    expr = EXPRESSIONS.get(table, {}).get(name, f"r->>'{name}'")
    if name in NUMERIC_STRINGS:
        return f"COALESCE(TRY_CAST({expr} AS DOUBLE), 0.0)"
    if name in LENIENT_NUMBERS:
        return f"TRY_CAST({expr} AS {sql_type})"
    if sql_type == "TIMESTAMP WITH TIME ZONE":
        return f"TRY_CAST({expr} AS TIMESTAMPTZ)"
    return f"CAST({expr} AS {sql_type})"


def staging_sql(table: str) -> str:
    """The SELECT that builds one staging table (uses $season)."""
    if table == "stg_scoring_rules":
        return _SCORING_SQL
    columns = ",\n  ".join(f'{_column_expression(table, name, sql_type)} AS "{name}"'
                           for name, sql_type in contract.columns(table))
    order = f"\nORDER BY {ORDER_BY[table]}" if table in ORDER_BY else ""
    return f"SELECT\n  {columns}\nFROM ({SOURCES[table]}){order}"


def _missing_fields(conn: duckdb.DuckDBPyConnection, table: str) -> list[str]:
    row = conn.execute(f"SELECT json_keys(r) FROM ({SOURCES[table]}) LIMIT 1").fetchone()
    if row is None:
        return []  # no rows: the table checks report empty tables
    return [field for field in REQUIRED_FIELDS[table] if field not in row[0]]


def _quote_path(path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def build_staging(conn: duckdb.DuckDBPyConnection, run: RawRun) -> None:
    """Create every staging table in `conn` from the files of one raw run."""
    from fpl_analytics.checks import DataCheckError

    conn.execute("CREATE OR REPLACE TEMP VIEW raw_bootstrap AS SELECT json AS j "
                 f"FROM read_json_objects({_quote_path(run.file(BOOTSTRAP))})")
    conn.execute("CREATE OR REPLACE TEMP VIEW raw_fixtures AS SELECT json "
                 f"FROM read_json_objects({_quote_path(run.file(FIXTURES))}, format = 'array')")
    conn.execute("CREATE OR REPLACE TEMP VIEW raw_summaries AS "
                 "SELECT CAST(json->>'player_id' AS BIGINT) AS pid, json AS j "
                 f"FROM read_json_objects({_quote_path(run.file(ELEMENT_SUMMARY))}, format = 'newline_delimited')")

    missing = {t: m for t in REQUIRED_FIELDS if (m := _missing_fields(conn, t))}
    if missing:
        raise DataCheckError([f"{t}: the API no longer sends {m}" for t, m in missing.items()])

    for table in STAGING_TABLES:
        contract.create_table(conn, table)
        conn.execute(f'INSERT INTO "{table}" BY NAME {staging_sql(table)}', {"season": run.season})


def read_table(conn: duckdb.DuckDBPyConnection, table: str) -> pd.DataFrame:
    """A staging table as a DataFrame for the pandas transforms, without the season column."""
    return conn.execute(f'SELECT * EXCLUDE (season) FROM "{table}"').fetchdf()


def next_event_id(events: pd.DataFrame) -> int | None:
    """Gameweek of the next transfer deadline, or None after the season ends."""
    upcoming = events[events["is_next"].astype(bool)]
    return int(upcoming.iloc[0]["id"]) if not upcoming.empty else None
