import duckdb
import numpy as np
import pandas as pd
import pytest

from fpl_analytics import contract
from fpl_analytics.checks import DataCheckError, check_against_previous, check_tables
from fpl_analytics.views import create_views


def _teams(**overrides) -> pd.DataFrame:
    df = pd.DataFrame({name: [1, 2] for name, _ in contract.columns("stg_teams")})
    df["id"] = [1, 2]
    df["name"] = ["Arsenal", "Brentford"]
    df["short_name"] = ["ARS", "BRE"]
    for key, value in overrides.items():
        df[key] = value
    return df


# --- contract -------------------------------------------------------------------

def test_an_all_null_column_gets_the_contract_type():
    """FPL sends teams' "strength" as null: pandas alone would store a NULL-typed column."""
    conn = duckdb.connect()
    contract.load_table(conn, "stg_teams", _teams(strength=[None, None]))
    types = dict(conn.execute("SELECT column_name, data_type FROM information_schema.columns "
                              "WHERE table_name = 'stg_teams'").fetchall())
    assert types["strength"] == "BIGINT"


def test_an_empty_frame_still_gets_every_column_and_type():
    conn = duckdb.connect()
    empty = pd.DataFrame(columns=[name for name, _ in contract.columns("mart_team_fixture_results")])
    contract.load_table(conn, "mart_team_fixture_results", empty)
    assert conn.execute("SELECT count(*) FROM mart_team_fixture_results").fetchone()[0] == 0
    contract_types = dict(contract.columns("mart_team_fixture_results"))
    actual = dict(conn.execute("SELECT column_name, data_type FROM information_schema.columns "
                               "WHERE table_name = 'mart_team_fixture_results'").fetchall())
    assert actual == contract_types


def test_a_missing_or_extra_column_is_a_schema_error():
    with pytest.raises(contract.SchemaError, match="missing columns.*strength"):
        contract.load_table(duckdb.connect(), "stg_teams", _teams().drop(columns="strength"))
    with pytest.raises(contract.SchemaError, match="not in the contract.*new_metric"):
        contract.load_table(duckdb.connect(), "stg_teams", _teams(new_metric=[1, 2]))


def test_a_fraction_in_an_integer_column_is_a_schema_error_not_a_silent_round():
    with pytest.raises(contract.SchemaError, match="strength.*fraction"):
        contract.load_table(duckdb.connect(), "stg_teams", _teams(strength=[2.5, np.nan]))
    # Whole numbers stored as float (pandas does this once a NaN appears) are fine.
    contract.load_table(duckdb.connect(), "stg_teams", _teams(strength=[3.0, np.nan]))


def test_schema_version_is_written_and_read_back():
    conn = duckdb.connect()
    assert contract.read_schema_version(conn) == 0  # a database from before the contract
    contract.write_meta(conn)
    assert contract.read_schema_version(conn) == contract.schema_version() >= 1


def test_check_database_finds_a_table_that_drifted():
    conn = duckdb.connect()
    for table in contract.table_names():
        contract.create_table(conn, table)
    with pytest.raises(contract.SchemaError, match="mart_players"):
        contract.check_database(conn)  # the view is missing
    create_views(conn)
    contract.check_database(conn)
    conn.execute("ALTER TABLE stg_teams ALTER strength TYPE DOUBLE")
    with pytest.raises(contract.SchemaError, match="stg_teams"):
        contract.check_database(conn)


# --- data checks ---------------------------------------------------------------

def _tables() -> dict[str, pd.DataFrame]:
    """The smallest set of tables that passes every check."""
    def frame(table, **values):
        df = pd.DataFrame({name: [None] * len(next(iter(values.values()))) for name, _ in contract.columns(table)})
        for key, value in values.items():
            df[key] = value
        return df

    return {
        "stg_teams": frame("stg_teams", id=[1, 2]),
        "stg_events": frame("stg_events", id=[1, 2]),
        "stg_fixtures": frame("stg_fixtures", id=[10, 11], team_h=[1, 2], team_a=[2, 1], event=[1, None]),
        "stg_players": frame("stg_players", id=[100, 101], team=[1, 2]),
        "stg_player_gameweeks": frame("stg_player_gameweeks", player_id=[100, 101], fixture_id=[10, 10]),
        "stg_player_past_seasons": frame("stg_player_past_seasons", player_id=[100], player_code=[5000],
                                         season_name=["2025/26"]),
        "stg_scoring_rules": frame("stg_scoring_rules", rule=["assists", "goals_scored"], position=["ALL", "DEF"]),
        "dim_team": frame("dim_team", id=[1, 2]),
        "dim_player": frame("dim_player", id=[100, 101], team=[1, 2]),
        "fct_player_market": frame("fct_player_market", id=[100, 101]),
        "fct_player_season": frame("fct_player_season", id=[100, 101]),
        "fct_player_projection": frame("fct_player_projection", id=[100, 101]),
        "mart_player_gameweeks": frame("mart_player_gameweeks", player_id=[100, 101], fixture_id=[10, 10],
                                       team_id=[1, 2]),
        "mart_team_fixture_results": frame("mart_team_fixture_results", fixture_id=[10, 10], team_id=[1, 2]),
        "mart_team_ratings": frame("mart_team_ratings", team_id=[1, 2]),
        "mart_team_fixtures": frame("mart_team_fixtures", fixture_id=[11, 11], team_id=[1, 2]),
    }


def test_sound_tables_pass():
    check_tables(_tables())


def test_duplicate_keys_fail():
    tables = _tables()
    tables["mart_player_gameweeks"] = pd.concat([tables["mart_player_gameweeks"]] * 2, ignore_index=True)
    with pytest.raises(DataCheckError, match="2 duplicate row.*player_id.*fixture_id"):
        check_tables(tables)


def test_an_empty_key_fails():
    tables = _tables()
    tables["dim_player"].loc[0, "id"] = None
    with pytest.raises(DataCheckError, match="dim_player: 1 row.*empty key"):
        check_tables(tables)


def test_orphan_foreign_keys_fail():
    tables = _tables()
    tables["mart_player_gameweeks"].loc[0, "fixture_id"] = 999
    tables["dim_player"].loc[1, "team"] = 77
    with pytest.raises(DataCheckError) as err:
        check_tables(tables)
    text = str(err.value)
    assert "mart_player_gameweeks.fixture_id: 1 row(s) not in stg_fixtures.id" in text
    assert "dim_player.team: 1 row(s) not in dim_team.id" in text


def test_a_required_table_with_no_rows_fails_but_empty_history_is_allowed():
    tables = _tables()
    for name in ["mart_player_gameweeks", "mart_team_fixture_results", "mart_team_fixtures"]:
        tables[name] = tables[name].iloc[0:0]
    check_tables(tables)  # before the first match of a season
    tables["dim_player"] = tables["dim_player"].iloc[0:0]
    with pytest.raises(DataCheckError, match="dim_player: no rows"):
        check_tables(tables)


def test_a_missing_table_fails():
    tables = _tables()
    del tables["stg_events"]
    with pytest.raises(DataCheckError, match="stg_events"):
        check_tables(tables)


PREVIOUS = {"season": "2026-27", "team_count": 20, "fixture_count": 380, "player_count": 680,
            "history_row_count": 10000}


def test_row_counts_may_grow_or_fall_a_little():
    check_against_previous({**PREVIOUS, "player_count": 690, "history_row_count": 9600}, "2026-27", PREVIOUS)


def test_a_large_fall_in_row_counts_fails():
    with pytest.raises(DataCheckError, match="player_count fell from 680 to 400"):
        check_against_previous({**PREVIOUS, "player_count": 400}, "2026-27", PREVIOUS)


def test_a_new_season_is_not_compared_with_the_old_one():
    check_against_previous({**PREVIOUS, "history_row_count": 0}, "2027-28", PREVIOUS)


def test_a_run_from_before_the_season_column_is_still_compared():
    old = {**PREVIOUS, "season": None, "fixture_count": None, "team_count": None}
    check_against_previous({**PREVIOUS, "fixture_count": 1}, "2026-27", old)  # no old count: no check
    with pytest.raises(DataCheckError):
        check_against_previous({**PREVIOUS, "player_count": 10}, "2026-27", old)


def test_no_previous_run_means_no_comparison():
    check_against_previous({"player_count": 1}, "2026-27", None)
