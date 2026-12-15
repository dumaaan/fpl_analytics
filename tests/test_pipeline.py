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

SAMPLE = json.loads(gzip.open(Path(__file__).parent / "fixtures" / "fpl_sample.json.gz", "rt").read())


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Point the pipeline at a temporary folder and at the sample instead of the API.
    `env.sample` can be changed before a run; `env.failing` holds player ids that fail."""

    class Env:
        db = tmp_path / "fpl.duckdb"
        sample = copy.deepcopy(SAMPLE)
        failing: set[int] = set()

    def fetch_one(pid):
        if pid in Env.failing:
            raise requests.HTTPError("429 Too Many Requests")
        return Env.sample["player_history"][str(pid)]

    real_fetch_all = player_history.fetch_all_player_history
    monkeypatch.setattr(pipeline, "DATA_DIR", tmp_path)
    monkeypatch.setattr(pipeline, "DB_PATH", Env.db)
    monkeypatch.setattr(pipeline, "TMP_DB_PATH", tmp_path / "fpl.duckdb.tmp")
    monkeypatch.setattr(pipeline, "PIPELINE_LOCK_PATH", tmp_path / ".pipeline.lock")
    monkeypatch.setattr(pipeline, "prune_raw_snapshots", lambda: None)
    monkeypatch.setattr(pipeline, "fetch_bootstrap_static", lambda: copy.deepcopy(Env.sample["bootstrap"]))
    monkeypatch.setattr(pipeline, "fetch_fixtures", lambda: copy.deepcopy(Env.sample["fixtures"]))
    monkeypatch.setattr(pipeline, "fetch_all_player_history",
                        lambda ids: real_fetch_all(ids, fetch_one=fetch_one, max_workers=4))
    monkeypatch.setattr(player_history, "save_raw_json", lambda name, data: None)
    monkeypatch.setenv("GITHUB_SHA", "abc123")
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    return Env


def _query(db: Path, sql: str):
    with duckdb.connect(str(db), read_only=True) as conn:
        return conn.execute(sql).fetchall()


def test_a_run_builds_every_table_to_the_contract(env):
    pipeline.run()
    with duckdb.connect(str(env.db), read_only=True) as conn:
        contract.check_database(conn)
        assert contract.read_schema_version(conn) == contract.schema_version()
        assert conn.execute("SELECT count(*) FROM mart_players").fetchone()[0] == 60
        assert conn.execute("SELECT count(*) FROM stg_teams").fetchone()[0] == 20
    assert not (env.db.parent / "fpl.duckdb.tmp").exists()


def test_the_run_log_records_counts_season_and_code(env):
    pipeline.run()
    (row,) = _query(env.db, "SELECT status, season, schema_version, code_version, runner, team_count, "
                            "fixture_count, player_count, history_row_count, duration_seconds >= 0, "
                            "run_id IS NOT NULL FROM data_refresh_log")
    assert row == ("success", "2026-27", contract.schema_version(), "abc123", "local", 20, 380, 60, 900, True, True)


def test_the_run_log_carries_over_including_rows_in_the_old_format(env):
    with duckdb.connect(str(env.db)) as conn:  # a database from before this change
        conn.execute("CREATE TABLE data_refresh_log (refreshed_at TIMESTAMPTZ, player_count BIGINT, "
                     "history_row_count BIGINT, status VARCHAR)")
        conn.execute("INSERT INTO data_refresh_log VALUES ('2026-12-01 09:30:00+00', 58, 880, 'success')")
    pipeline.run()
    pipeline.run()
    rows = _query(env.db, "SELECT player_count, run_id IS NULL FROM data_refresh_log ORDER BY refreshed_at")
    assert rows == [(58, True), (60, False), (60, False)]


def test_a_player_whose_fetch_keeps_failing_stops_the_run_and_keeps_the_old_data(env):
    pipeline.run()
    before = env.db.read_bytes()
    env.failing = {int(next(iter(env.sample["player_history"])))}
    with pytest.raises(IncompleteFetchError):
        pipeline.run()
    assert env.db.read_bytes() == before


def test_a_partial_response_is_caught_by_the_row_count_check(env):
    pipeline.run()
    before = env.db.read_bytes()
    # The API returns only half the players, and the fetch of each one works.
    env.sample["bootstrap"]["elements"] = env.sample["bootstrap"]["elements"][:30]
    with pytest.raises(DataCheckError, match="player_count fell from 60 to 30"):
        pipeline.run()
    assert env.db.read_bytes() == before
    assert not (env.db.parent / "fpl.duckdb.tmp").exists()


def test_broken_data_from_the_api_stops_the_run_before_loading(env):
    env.sample["fixtures"].append(dict(env.sample["fixtures"][0]))  # the same fixture twice
    with pytest.raises(DataCheckError, match="stg_fixtures: 1 duplicate"):
        pipeline.run()
    assert not env.db.exists()


def test_a_table_that_no_longer_matches_the_contract_stops_the_run(env, monkeypatch):
    real = pipeline.build_mart_players

    def with_new_column(*args, **kwargs):
        df = real(*args, **kwargs)
        df["new_metric"] = 1.0
        return df

    monkeypatch.setattr(pipeline, "build_mart_players", with_new_column)
    with pytest.raises(contract.SchemaError, match="new_metric"):
        pipeline.run()
    assert not env.db.exists()
