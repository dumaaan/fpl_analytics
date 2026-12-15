"""The whole pipeline run, on a small sample of real API responses (all 20
teams, all fixtures, 3 players per team), with no network."""

import copy
import gzip
import json
from pathlib import Path

import duckdb
import pytest
import requests

import fpl_analytics.fetch.player_history as player_history
import fpl_analytics.pipeline as pipeline
from fpl_analytics import contract
from fpl_analytics.checks import DataCheckError
from fpl_analytics.fetch.player_history import IncompleteFetchError
from fpl_analytics.storage import RawStore

SAMPLE = json.loads(gzip.open(Path(__file__).parent / "fixtures" / "fpl_sample.json.gz", "rt").read())
# Past-season totals for the first sample player, in the API's shape.
FIRST_PLAYER = SAMPLE["bootstrap"]["elements"][0]
HISTORY_PAST = [
    {"season_name": name, "element_code": FIRST_PLAYER["code"], "start_cost": 55, "end_cost": 60,
     "total_points": points, "minutes": 3000, "goals_scored": 1, "assists": 2, "clean_sheets": 10,
     "goals_conceded": 30, "own_goals": 0, "penalties_saved": 0, "penalties_missed": 0, "yellow_cards": 2,
     "red_cards": 0, "saves": 0, "bonus": 8, "bps": 500, "influence": "400.2", "creativity": "100.0",
     "threat": "50.0", "ict_index": "55.0", "clearances_blocks_interceptions": 40, "recoveries": 100,
     "tackles": 30, "defensive_contribution": 0, "starts": 34, "expected_goals": "1.50",
     "expected_assists": "2.10", "expected_goal_involvements": "3.60", "expected_goals_conceded": "31.00"}
    for name, points in [("2024/25", 120), ("2025/26", 140)]
]


class NoNetwork(AssertionError):
    pass


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Point the pipeline at a temporary folder and at the sample instead of the API.
    `env.sample` can be changed before a run; `env.failing` holds player ids that fail;
    `env.offline()` makes every API call fail."""

    class Env:
        db = tmp_path / "fpl.duckdb"
        raw = tmp_path / "raw"
        sample = copy.deepcopy(SAMPLE)
        failing: set[int] = set()
        calls = 0

        @staticmethod
        def offline():
            def refuse(*a, **k):
                raise NoNetwork("the API was called")
            monkeypatch.setattr(pipeline, "fetch_bootstrap_static", refuse)
            monkeypatch.setattr(pipeline, "fetch_fixtures", refuse)
            monkeypatch.setattr(pipeline, "fetch_all_player_history", refuse)

    def fetch_one(pid):
        if pid in Env.failing:
            raise requests.HTTPError("429 Too Many Requests")
        past = HISTORY_PAST if pid == FIRST_PLAYER["id"] else []
        return {"history": Env.sample["player_history"][str(pid)], "history_past": past, "fixtures": []}

    def bootstrap():
        Env.calls += 1
        return copy.deepcopy(Env.sample["bootstrap"])

    real_fetch_all = player_history.fetch_all_player_history
    monkeypatch.setattr(pipeline, "DATA_DIR", tmp_path)
    monkeypatch.setattr(pipeline, "DB_PATH", Env.db)
    monkeypatch.setattr(pipeline, "RAW_DIR", Env.raw)
    monkeypatch.setattr(pipeline, "PIPELINE_LOCK_PATH", tmp_path / ".pipeline.lock")
    monkeypatch.setattr(pipeline, "fetch_bootstrap_static", bootstrap)
    monkeypatch.setattr(pipeline, "fetch_fixtures", lambda: copy.deepcopy(Env.sample["fixtures"]))
    monkeypatch.setattr(pipeline, "fetch_all_player_history",
                        lambda ids: real_fetch_all(ids, fetch_one=fetch_one, max_workers=4))
    monkeypatch.setenv("GITHUB_SHA", "abc123")
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    return Env


def _query(db: Path, sql: str):
    with duckdb.connect(str(db), read_only=True) as conn:
        return conn.execute(sql).fetchall()


def _snapshot(db: Path) -> dict:
    """Every table's rows, to compare two databases."""
    with duckdb.connect(str(db), read_only=True) as conn:
        return {t: sorted(map(repr, conn.execute(f'SELECT * FROM "{t}"').fetchall()))
                for t in contract.table_names() + contract.view_names() if t != "data_refresh_log"}


# --- The database ---------------------------------------------------------------

def test_a_run_builds_every_table_and_view_to_the_contract(env):
    pipeline.run()
    with duckdb.connect(str(env.db), read_only=True) as conn:
        contract.check_database(conn)
        assert contract.read_schema_version(conn) == contract.schema_version()
        counts = {t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                  for t in ["stg_teams", "stg_players", "dim_player", "fct_player_season", "mart_players"]}
        seasons = conn.execute("SELECT DISTINCT season FROM stg_players UNION SELECT season FROM dim_player").fetchall()
    assert counts == {"stg_teams": 20, "stg_players": 60, "dim_player": 60, "fct_player_season": 60,
                      "mart_players": 60}
    assert seasons == [("2026-27",)]
    assert not (env.db.parent / "fpl.duckdb.tmp").exists()


def test_stable_codes_and_past_seasons_are_kept(env):
    pipeline.run()
    rows = _query(env.db, "SELECT player_id, player_code, season_name, total_points, influence "
                          "FROM stg_player_past_seasons ORDER BY season_name")
    assert rows == [(FIRST_PLAYER["id"], FIRST_PLAYER["code"], "2024/25", 120, 400.2),
                    (FIRST_PLAYER["id"], FIRST_PLAYER["code"], "2025/26", 140, 400.2)]
    assert _query(env.db, "SELECT count(*) FROM dim_team WHERE code IS NULL") == [(0,)]


def test_scoring_rules_are_stored(env):
    pipeline.run()
    rules = dict(((r, p), v) for r, p, v in _query(env.db, "SELECT rule, position, points FROM stg_scoring_rules"))
    assert rules[("goals_scored", "GKP")] == 10 and rules[("assists", "ALL")] == 3


def test_the_run_log_records_counts_season_code_and_raw_run(env):
    pipeline.run()
    (row,) = _query(env.db, "SELECT status, season, schema_version, code_version, runner, team_count, "
                            "fixture_count, player_count, history_row_count, raw_run FROM data_refresh_log")
    stamp = RawStore(env.raw).find("latest").stamp
    assert row == ("success", "2026-27", contract.schema_version(), "abc123", "local", 20, 380, 60, 900, stamp)


def test_the_run_log_carries_over_including_rows_in_the_old_format(env):
    with duckdb.connect(str(env.db)) as conn:  # a database from before the contract
        conn.execute("CREATE TABLE data_refresh_log (refreshed_at TIMESTAMPTZ, player_count BIGINT, "
                     "history_row_count BIGINT, status VARCHAR)")
        conn.execute("INSERT INTO data_refresh_log VALUES ('2026-12-01 09:30:00+00', 58, 880, 'success')")
    pipeline.run()
    env.offline()
    pipeline.run(from_raw="latest")
    rows = _query(env.db, "SELECT player_count, run_id IS NULL FROM data_refresh_log ORDER BY refreshed_at")
    assert rows == [(58, True), (60, False), (60, False)]


# --- The raw store --------------------------------------------------------------

def test_each_run_is_kept_complete_in_the_raw_store(env):
    pipeline.run()
    pipeline.run()
    runs = RawStore(env.raw).runs()
    assert len(runs) == 2 and runs[0].stamp < runs[1].stamp
    run = runs[-1]
    assert run.season == "2026-27"
    assert run.manifest()["files"]["element_summary.jsonl.gz"] == 60
    summaries = run.read_jsonl("element_summary.jsonl.gz")
    assert [s["player_id"] for s in summaries] == sorted(s["player_id"] for s in summaries)
    assert {"history", "history_past", "fixtures"} <= set(summaries[0]["response"])


def test_a_rebuild_from_raw_makes_no_api_calls_and_the_same_data(env, tmp_path):
    pipeline.run()
    env.offline()
    rebuilt = tmp_path / "rebuilt.duckdb"
    pipeline.run(from_raw="latest", output=rebuilt)
    assert _snapshot(rebuilt) == _snapshot(env.db)


def test_an_older_raw_run_cannot_replace_the_current_database(env, tmp_path):
    pipeline.run()
    first = RawStore(env.raw).find("latest").stamp
    pipeline.run()
    env.offline()
    with pytest.raises(ValueError, match="not the latest"):
        pipeline.run(from_raw=first)
    pipeline.run(from_raw=first, output=tmp_path / "old.duckdb")  # allowed elsewhere


def test_a_failed_fetch_leaves_no_raw_run_and_the_old_data(env):
    pipeline.run()
    before = env.db.read_bytes()
    env.failing = {FIRST_PLAYER["id"]}
    with pytest.raises(IncompleteFetchError):
        pipeline.run()
    assert env.db.read_bytes() == before
    assert len(RawStore(env.raw).runs()) == 1
    assert not list(env.raw.rglob("*.tmp"))


def test_old_snapshots_are_imported_into_the_raw_store(env):
    env.raw.mkdir(parents=True)
    stamp = "20261213T093006Z"
    (env.raw / f"{stamp}_bootstrap_static.json").write_text(json.dumps(env.sample["bootstrap"]))
    (env.raw / f"{stamp}_fixtures.json").write_text(json.dumps(env.sample["fixtures"]))
    (env.raw / "20261213T093021Z_player_history.json").write_text(json.dumps(env.sample["player_history"]))
    env.offline()
    pipeline.run(from_raw="2026-12-13")
    run = RawStore(env.raw).find("2026-12-13")
    assert run.stamp == stamp and run.manifest()["source"] == "legacy import"
    assert sorted(p.name for p in (env.raw / "legacy").iterdir()) == [
        f"{stamp}_bootstrap_static.json", f"{stamp}_fixtures.json", "20261213T093021Z_player_history.json"]
    assert _query(env.db, "SELECT count(*) FROM stg_player_gameweeks") == [(900,)]


# --- Checks stop bad data -------------------------------------------------------

def test_a_partial_response_is_caught_by_the_row_count_check(env):
    pipeline.run()
    before = env.db.read_bytes()
    # The API returns only half the players, and the fetch of each one works.
    env.sample["bootstrap"]["elements"] = env.sample["bootstrap"]["elements"][:30]
    with pytest.raises(DataCheckError, match="player_count fell from 60 to 30"):
        pipeline.run()
    assert env.db.read_bytes() == before
    assert not (env.db.parent / "fpl.duckdb.tmp").exists()


def test_broken_data_from_the_api_stops_the_run_before_the_marts(env):
    env.sample["fixtures"].append(dict(env.sample["fixtures"][0]))  # the same fixture twice
    with pytest.raises(DataCheckError, match="stg_fixtures: 1 duplicate"):
        pipeline.run()
    assert not env.db.exists()


def test_a_field_the_api_stops_sending_stops_the_run(env):
    for element in env.sample["bootstrap"]["elements"]:
        del element["now_cost"]
    with pytest.raises(DataCheckError, match="stg_players: the API no longer sends \\['now_cost'\\]"):
        pipeline.run()


def test_a_new_metric_that_no_table_holds_stops_the_run(env, monkeypatch):
    real = pipeline.build_mart_players

    def with_new_column(*args, **kwargs):
        return real(*args, **kwargs).assign(new_metric=1.0)

    monkeypatch.setattr(pipeline, "build_mart_players", with_new_column)
    with pytest.raises(contract.SchemaError, match="new_metric"):
        pipeline.run()
    assert not env.db.exists()
