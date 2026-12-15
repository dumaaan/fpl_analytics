"""Data checks that run before the new database replaces the old one.

A failed check stops the run and keeps the previous database, so the
dashboard never shows data that is known to be broken. Every check collects
its problems, and one DataCheckError lists them all.
"""

import pandas as pd

from fpl_analytics import contract

# Tables that must have rows in every run. The others can be empty: before the
# first match there is no gameweek history, and after the last gameweek there
# are no upcoming fixtures.
REQUIRED_NON_EMPTY = ["stg_teams", "stg_events", "stg_fixtures", "stg_players", "stg_scoring_rules",
                      "dim_team", "dim_player", "fct_player_market", "fct_player_season", "fct_player_projection"]

# Foreign keys: (table, columns) -> (parent table, parent columns).
FOREIGN_KEYS = [
    ("stg_players", ["team"], "stg_teams", ["id"]),
    ("stg_player_gameweeks", ["player_id"], "stg_players", ["id"]),
    ("stg_player_gameweeks", ["fixture_id"], "stg_fixtures", ["id"]),
    ("stg_player_past_seasons", ["player_id"], "stg_players", ["id"]),
    ("stg_fixtures", ["team_h"], "stg_teams", ["id"]),
    ("stg_fixtures", ["team_a"], "stg_teams", ["id"]),
    ("stg_fixtures", ["event"], "stg_events", ["id"]),
    ("dim_player", ["team"], "dim_team", ["id"]),
    ("fct_player_market", ["id"], "dim_player", ["id"]),
    ("fct_player_season", ["id"], "dim_player", ["id"]),
    ("fct_player_projection", ["id"], "dim_player", ["id"]),
    ("mart_player_gameweeks", ["player_id"], "dim_player", ["id"]),
    ("mart_player_gameweeks", ["fixture_id"], "stg_fixtures", ["id"]),
    ("mart_player_gameweeks", ["team_id"], "stg_teams", ["id"]),
    ("mart_team_fixture_results", ["fixture_id"], "stg_fixtures", ["id"]),
    ("mart_team_fixtures", ["fixture_id"], "stg_fixtures", ["id"]),
    ("mart_team_ratings", ["team_id"], "stg_teams", ["id"]),
]

# Row counts that must not fall by more than this fraction from the previous
# successful run of the same season. These tables only grow during a season;
# a fall means a partial response from the API.
MAX_ROW_COUNT_DROP = 0.05
ROW_COUNTS_COMPARED = ["team_count", "fixture_count", "player_count", "history_row_count"]


class DataCheckError(RuntimeError):
    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__(f"{len(problems)} data check(s) failed: " + "; ".join(problems))


def _key_problems(name: str, df: pd.DataFrame, key: list[str] | None = None) -> list[str]:
    key = key if key is not None else contract.primary_key(name)
    if not key or df.empty:
        return []
    problems = []
    nulls = int(df[key].isna().any(axis=1).sum())
    if nulls:
        problems.append(f"{name}: {nulls} row(s) with an empty key {key}")
    duplicates = int(df.duplicated(subset=key).sum())
    if duplicates:
        problems.append(f"{name}: {duplicates} duplicate row(s) for key {key}")
    return problems


def _foreign_key_problems(tables: dict[str, pd.DataFrame]) -> list[str]:
    problems = []
    for child, child_cols, parent, parent_cols in FOREIGN_KEYS:
        df = tables[child]
        if df.empty:
            continue
        values = df[child_cols].dropna()
        known = pd.MultiIndex.from_frame(tables[parent][parent_cols].astype("Int64"))
        orphans = ~pd.MultiIndex.from_frame(values.astype("Int64")).isin(known)
        if orphans.any():
            sample = values[orphans].drop_duplicates().head(3).to_dict("records")
            problems.append(
                f"{child}.{','.join(child_cols)}: {int(orphans.sum())} row(s) not in "
                f"{parent}.{','.join(parent_cols)} (e.g. {sample})"
            )
        nulls = int(df[child_cols].isna().any(axis=1).sum())
        # A fixture with no gameweek yet (postponed, not yet rescheduled) has an empty event.
        if nulls and (child, child_cols) != ("stg_fixtures", ["event"]):
            problems.append(f"{child}.{','.join(child_cols)}: {nulls} row(s) empty")
    return problems


def check_staging(tables: dict[str, pd.DataFrame]) -> None:
    """Unique, non-empty keys in the staging tables, before the marts are built.
    The transforms assume unique keys: a duplicate fixture would fail there
    with an unclear pandas error, or double a player's points."""
    problems = []
    for name, df in tables.items():
        problems += _key_problems(name, df)
    if problems:
        raise DataCheckError(problems)


def check_tables(tables: dict[str, pd.DataFrame]) -> None:
    """Checks on the new data alone: every contract table present, required
    tables not empty, unique keys, and no orphan foreign keys."""
    missing = [name for name in contract.table_names() if name != "data_refresh_log" and name not in tables]
    if missing:
        raise DataCheckError([f"no data for tables {missing}"])
    problems = [f"{name}: no rows" for name in REQUIRED_NON_EMPTY if tables[name].empty]
    for name, df in tables.items():
        problems += _key_problems(name, df)
    if not problems:  # orphan checks need sound keys
        problems += _foreign_key_problems(tables)
    if problems:
        raise DataCheckError(problems)


def check_against_previous(counts: dict[str, int], season: str | None, previous: dict | None) -> None:
    """Compare row counts with the previous successful run of the same season.
    A run from before this check has no season; it is compared too."""
    if previous is None:
        return
    previous_season = previous.get("season")
    if previous_season is not None and previous_season != season:
        return  # a new season starts from zero
    problems = []
    for key in ROW_COUNTS_COMPARED:
        before, now = previous.get(key), counts.get(key)
        if before is None or pd.isna(before) or now is None or before == 0:
            continue
        if now < before * (1 - MAX_ROW_COUNT_DROP):
            problems.append(f"{key} fell from {int(before)} to {now} since the previous run")
    if problems:
        raise DataCheckError(problems)
