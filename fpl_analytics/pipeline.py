import fcntl
import logging
import os
import subprocess
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path


from fpl_analytics import contract
from fpl_analytics.checks import check_against_previous, check_staging, check_tables
from fpl_analytics.paths import DATA_DIR, DB_PATH, PIPELINE_LOCK_PATH, PROJECT_ROOT, RAW_DIR
from fpl_analytics.db import append_refresh_log, create_refresh_log, get_connection
from fpl_analytics.logs import step
from fpl_analytics.fetch.bootstrap import fetch_bootstrap_static
from fpl_analytics.fetch.fixtures import fetch_fixtures
from fpl_analytics.fetch.player_history import fetch_all_player_history
from fpl_analytics.storage import (
    BOOTSTRAP,
    ELEMENT_SUMMARY,
    FIXTURES,
    RawRun,
    RawStore,
    import_legacy_snapshots,
    season_of,
)
from fpl_analytics.transform.marts import (
    attach_team_xg,
    build_mart_player_gameweeks,
    build_mart_players,
    split_player_mart,
)
from fpl_analytics.transform.scoring import Scoring
from fpl_analytics.transform.staging import STAGING_TABLES, build_staging, next_event_id, read_table
from fpl_analytics.views import create_views
from fpl_analytics.transform.teams import (
    build_team_fixture_results,
    build_team_ratings,
    build_upcoming_team_fixtures,
)

log = logging.getLogger(__name__)


class PipelineBusy(RuntimeError):
    """Another pipeline run holds the lock."""


@contextmanager
def pipeline_lock():
    """Exclusive lock for one pipeline run. Two runs would write the same
    temporary database file. The lock ends with the process, even on a crash."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(PIPELINE_LOCK_PATH, "w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise PipelineBusy("Another data refresh is running. Wait for it to finish.") from None
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def run(from_raw: str | None = None, output: Path | None = None) -> None:
    """Fetch from the API into the raw store, then build the database from
    that raw run. With `from_raw` ("latest", a date or a run stamp), build
    from a run already in the store, with no API calls. A run older than the
    latest needs `output`, so it cannot replace the current database."""
    with pipeline_lock():
        _run(from_raw, output)


def code_version() -> str | None:
    """The git commit that built the data: GITHUB_SHA in GitHub Actions, else the checkout's HEAD."""
    if os.environ.get("GITHUB_SHA"):
        return os.environ["GITHUB_SHA"]
    try:
        result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=PROJECT_ROOT, capture_output=True,
                                text=True, timeout=5)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    return result.stdout.strip() or None


def fetch_to_raw(store: RawStore, started: datetime) -> RawRun:
    """Fetch every source and save it as one complete raw run."""
    with step(log, "Fetching bootstrap-static (players, teams, gameweeks, scoring)"):
        bootstrap = fetch_bootstrap_static()
    writer = store.begin_run(season_of(bootstrap["events"]), started, unique=True)
    try:
        writer.put_json(BOOTSTRAP, bootstrap)
        with step(log, "Fetching fixtures"):
            fixtures = fetch_fixtures()
        writer.put_json(FIXTURES, fixtures)
        player_ids = [element["id"] for element in bootstrap["elements"]]
        with step(log, f"Fetching element-summary for {len(player_ids)} players"):
            summaries = fetch_all_player_history(player_ids)
        writer.put_jsonl(ELEMENT_SUMMARY, ({"player_id": pid, "response": summaries[pid]} for pid in sorted(summaries)))
        run = writer.commit(source="api", players=len(player_ids), fixtures=len(fixtures))
    except BaseException:
        writer.abort()
        raise
    log.info("Saved raw run %s (%s) to %s", run.stamp, run.season, run.path)
    return run


def _run(from_raw: str | None = None, output: Path | None = None) -> None:
    started = datetime.now(timezone.utc)
    store = RawStore(RAW_DIR)
    if import_legacy_snapshots(store, RAW_DIR):
        log.info("Moved the old raw snapshots into the raw store.")

    if from_raw:
        run = store.find(from_raw)
        if output is None and run.stamp != store.find("latest").stamp:
            raise ValueError(f"Raw run {run.stamp} is not the latest. Give --output, so it cannot "
                             "replace the current database with older data.")
        log.info("Building from raw run %s (%s), no API calls.", run.stamp, run.season)
    else:
        run = fetch_to_raw(store, started)

    target = Path(output) if output else DB_PATH
    tmp_path = target.with_name(target.name + ".tmp")
    tmp_path.unlink(missing_ok=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = get_connection(tmp_path)
    try:
        conn.execute("SET TimeZone = 'UTC'")
        with step(log, "Building staging tables from the raw files"):
            build_staging(conn, run)
        staging = {table: read_table(conn, table) for table in STAGING_TABLES}
        check_staging(staging)
        log.info("Staging: %d teams, %d players, %d fixtures, %d player-gameweek rows",
                 len(staging["stg_teams"]), len(staging["stg_players"]), len(staging["stg_fixtures"]),
                 len(staging["stg_player_gameweeks"]))

        log.info("Building marts...")
        teams_df, events_df, fixtures_df = staging["stg_teams"], staging["stg_events"], staging["stg_fixtures"]
        players_raw_df, history_df = staging["stg_players"], staging["stg_player_gameweeks"]
        scoring = Scoring.from_rules(staging["stg_scoring_rules"])
        player_gameweeks_df = build_mart_player_gameweeks(history_df, players_raw_df, fixtures_df, scoring)
        team_results_df = build_team_fixture_results(player_gameweeks_df, fixtures_df)
        player_gameweeks_df = attach_team_xg(player_gameweeks_df, team_results_df)
        team_ratings_df = build_team_ratings(team_results_df, teams_df, fixtures_df)
        upcoming_df = build_upcoming_team_fixtures(fixtures_df, team_ratings_df, next_event_id(events_df))
        mart_players_df = build_mart_players(
            players_raw_df, teams_df, player_gameweeks_df, team_ratings_df, upcoming_df, scoring
        )
        marts = {
            "mart_player_gameweeks": player_gameweeks_df,
            "mart_team_fixture_results": team_results_df,
            "mart_team_ratings": team_ratings_df,
            "mart_team_fixtures": upcoming_df,
            "dim_team": teams_df[["id", "code", "name", "short_name"]].assign(season=run.season),
            **split_player_mart(mart_players_df, run.season),
        }

        unexplained = int(player_gameweeks_df["pts_unexplained"].abs().gt(0).sum())
        if unexplained:
            log.warning("%d player-gameweek rows have points the scoring rules do not explain. "
                        "Check game_config.scoring for a rule change.", unexplained)

        log.info("Checking the data...")
        check_tables({**staging, **marts})
        counts = {
            "team_count": len(teams_df),
            "fixture_count": len(fixtures_df),
            "player_count": len(mart_players_df),
            "history_row_count": len(history_df),
        }

        log.info("Loading marts into DuckDB...")
        for name, df in marts.items():
            contract.load_table(conn, name, df)
        create_views(conn)
        contract.write_meta(conn)
        previous = create_refresh_log(conn, target)
        check_against_previous(counts, run.season, previous)
        finished = datetime.now(timezone.utc)
        append_refresh_log(conn, {
            "run_id": uuid.uuid4().hex,
            "refreshed_at": finished,
            "started_at": started,
            "duration_seconds": (finished - started).total_seconds(),
            "status": "success",
            "season": run.season,
            "schema_version": contract.schema_version(),
            "code_version": code_version(),
            "runner": "github-actions" if os.environ.get("GITHUB_ACTIONS") == "true" else "local",
            "raw_run": run.stamp,
            **counts,
            "unexplained_points_rows": unexplained,
        })
        contract.check_database(conn)
    except BaseException:
        conn.close()
        tmp_path.unlink(missing_ok=True)
        raise
    conn.close()

    # Atomic swap: readers see either the old database or the new one.
    os.replace(tmp_path, target)
    log.info("Done in %.0f s. %d teams, %d fixtures, %d players, %d player-gameweek rows -> %s",
             (datetime.now(timezone.utc) - started).total_seconds(), counts["team_count"],
             counts["fixture_count"], counts["player_count"], counts["history_row_count"], target)


if __name__ == "__main__":  # the same options and logging as `fpl-pipeline`
    from fpl_analytics.cli import run_pipeline

    run_pipeline()
