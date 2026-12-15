import numpy as np
import pandas as pd

from fpl_analytics.rules import OUTFIELD_POSITIONS
from fpl_analytics.settings import (
    BLANK_POINTS,
    HAUL_POINTS,
    MIN_MINUTES_FOR_PER_90,
    RECENT_FORM_GWS,
    RECENT_FORM_MIN_MINUTES,
)
from fpl_analytics.transform.metrics import per_90, safe_divide, shrunk_rate
from fpl_analytics.transform.sql import query
from fpl_analytics.transform.projection import model_inputs, project_fixtures, summarize_projections, xpts_per_90
from fpl_analytics.transform.scoring import POINT_SOURCES, Scoring, add_points_breakdown
from fpl_analytics.transform.teams import assign_team_ids

# FPL's own pre-computed per-90 fields get the same small-sample floor as
# per_90() (they come straight from the API, so they skip that function).
FPL_NATIVE_PER_90_COLUMNS = [
    "defensive_contribution_per_90",
    "clean_sheets_per_90",
    "starts_per_90",
    "expected_goals_per_90",
    "expected_assists_per_90",
    "expected_goal_involvements_per_90",
    "expected_goals_conceded_per_90",
    "saves_per_90",
    "goals_conceded_per_90",
]

# The player tables that build_mart_players' output is split into, in schema.json.
# team_name and team_short come from dim_team in the mart_players view.
PLAYER_TABLES = ["dim_player", "fct_player_market", "fct_player_season", "fct_player_projection"]
FROM_DIM_TEAM = ["team_name", "team_short"]


def build_mart_player_gameweeks(
    history: pd.DataFrame,
    players_raw: pd.DataFrame,
    fixtures: pd.DataFrame,
    scoring: Scoring,
) -> pd.DataFrame:
    """One row per player per team fixture, with the team played for, the
    points split by source, and DefCon hit / near-miss flags."""
    df = history.copy()
    df["position"] = df["player_id"].map(players_raw.set_index("id")["position"]).fillna("Unknown")
    df["team_id"] = assign_team_ids(df, fixtures) if not df.empty else pd.Series(dtype="Int64")
    return add_points_breakdown(df, scoring)


def attach_team_xg(player_gameweeks: pd.DataFrame, team_results: pd.DataFrame) -> pd.DataFrame:
    df = player_gameweeks.copy()
    lookup = team_results.set_index(["fixture_id", "team_id"])["xg"]
    df["team_xg"] = lookup.reindex(list(zip(df["fixture_id"], df["team_id"]))).to_numpy()
    return df


_POINT_SUMS = ",\n    ".join(f"coalesce(sum(pts_{s}), 0) AS pts_{s}" for s in POINT_SOURCES)

_GAMEWEEK_AGGREGATES_SQL = f"""
WITH pg AS (
    SELECT *, total_points - pts_appearance AS non_appearance_points FROM player_gameweeks
),
all_rows AS (
    SELECT player_id,
    count(*) AS team_fixtures,
    coalesce(sum(expected_goals), 0) AS player_xg_total,
    coalesce(sum(team_xg), 0) AS team_xg_total,
    {_POINT_SUMS},
    coalesce(sum(pts_unexplained), 0) AS pts_unexplained
    FROM pg GROUP BY player_id
),
-- Only matches the player actually played. Rows with 0 minutes would add 0 to
-- every total but 1 to every count, and halve rates for one missed game.
played AS (
    SELECT player_id,
    count(*) AS games_played,
    count_if(minutes >= 60) AS games_60,
    avg(CAST(goals_scored + assists > 0 AS DOUBLE)) AS return_rate,
    avg(CAST(total_points >= $haul AS DOUBLE)) AS haul_rate,
    avg(CAST(total_points <= $blank AS DOUBLE)) AS blank_rate,
    quantile_cont(total_points, 0.9) AS ceiling,
    stddev_samp(total_points) AS volatility,
    avg(non_appearance_points) AS avg_non_appearance_points,
    count_if(defcon_hit) AS defcon_hits,
    count_if(defcon_near_miss) AS defcon_near_misses
    FROM pg WHERE minutes > 0 GROUP BY player_id
),
recent AS (
    SELECT player_id,
    sum(minutes) AS recent_minutes,
    sum(expected_goal_involvements) AS recent_xgi,
    sum(total_points) AS points_last_4
    FROM pg WHERE round > (SELECT max(round) FROM pg) - $recent_gws GROUP BY player_id
)
SELECT * EXCLUDE (played.player_id, recent.player_id)
FROM all_rows
LEFT JOIN played ON played.player_id = all_rows.player_id
LEFT JOIN recent ON recent.player_id = all_rows.player_id
ORDER BY all_rows.player_id
"""


def _gameweek_aggregates(player_gameweeks: pd.DataFrame) -> pd.DataFrame:
    """Season aggregates that need per-match rows, one row per player (index player_id)."""
    sql = (_GAMEWEEK_AGGREGATES_SQL.replace("$haul", str(HAUL_POINTS)).replace("$blank", str(BLANK_POINTS))
           .replace("$recent_gws", str(RECENT_FORM_GWS)))
    return query(sql, player_gameweeks=player_gameweeks).set_index("player_id")


def build_mart_players(
    players_raw: pd.DataFrame,
    teams: pd.DataFrame,
    player_gameweeks: pd.DataFrame,
    team_ratings: pd.DataFrame,
    upcoming_fixtures: pd.DataFrame,
    scoring: Scoring,
) -> pd.DataFrame:
    """One row per player: identity, season totals, and every derived metric."""
    df = players_raw.merge(
        teams[["id", "name", "short_name"]].rename(
            columns={"id": "team", "name": "team_name", "short_name": "team_short"}
        ),
        on="team",
        how="left",
    )

    df["price"] = df["now_cost"] / 10.0
    df["price_change_start"] = df["cost_change_start"] / 10.0
    df["transfers_net_event"] = df["transfers_in_event"] - df["transfers_out_event"]
    minutes = df["minutes"]
    below_floor = minutes < MIN_MINUTES_FOR_PER_90

    for col in FPL_NATIVE_PER_90_COLUMNS:
        df.loc[below_floor, col] = np.nan

    # --- Season rates -----------------------------------------------------
    df["goals_per_90"] = per_90(df["goals_scored"], minutes)
    df["assists_per_90"] = per_90(df["assists"], minutes)
    df["xg_per_90"] = per_90(df["expected_goals"], minutes)
    df["xa_per_90"] = per_90(df["expected_assists"], minutes)
    df["xgi_per_90"] = df["xg_per_90"] + df["xa_per_90"]
    df["goal_involvement_per_90"] = df["goals_per_90"] + df["assists_per_90"]
    df["points_per_90"] = per_90(df["total_points"], minutes)
    df["bonus_per_90"] = per_90(df["bonus"], minutes)
    df["bps_per_90"] = per_90(df["bps"], minutes)
    df["ict_index_per_90"] = per_90(df["ict_index"], minutes)
    df["threat_per_90"] = per_90(df["threat"], minutes)
    df["creativity_per_90"] = per_90(df["creativity"], minutes)
    df["card_points_per_90"] = per_90(
        df["yellow_cards"] * scoring.value("yellow_cards", "") + df["red_cards"] * scoring.value("red_cards", ""),
        minutes,
    )
    df["points_per_million"] = safe_divide(df["total_points"], df["price"])

    df["goals_minus_xg"] = df["goals_scored"] - df["expected_goals"]
    df["assists_minus_xa"] = df["assists"] - df["expected_assists"]
    df["goal_involvement_overperformance"] = df["goals_minus_xg"] + df["assists_minus_xa"]
    df["goals_prevented"] = df["expected_goals_conceded"] - df["goals_conceded"]

    goal_involvements = df["goals_scored"] + df["assists"]
    df["minutes_per_goal_involvement"] = safe_divide(minutes, goal_involvements)
    df["minutes_per_xgi"] = safe_divide(minutes, df["expected_goal_involvements"]).where(~below_floor)

    df["cbit"] = df["clearances_blocks_interceptions"] + df["tackles"]
    df["cbirt"] = df["cbit"] + df["recoveries"]
    df["tackles_per_90"] = per_90(df["tackles"], minutes)
    df["cbi_per_90"] = per_90(df["clearances_blocks_interceptions"], minutes)
    df["recoveries_per_90"] = per_90(df["recoveries"], minutes)

    # --- Roles and availability ------------------------------------------
    df["is_penalty_taker"] = df["penalties_order"] == 1
    chance = df["chance_of_playing_next_round"]
    df["availability"] = np.where(df["status"] == "a", 1.0, (chance / 100).fillna(0.0))

    # --- Per-match aggregates ---------------------------------------------
    if not player_gameweeks.empty:
        agg = _gameweek_aggregates(player_gameweeks)
        df = df.merge(agg, left_on="id", right_index=True, how="left")
    else:
        agg = pd.DataFrame()
    count_cols = ["team_fixtures", "games_played", "games_60", "defcon_hits", "defcon_near_misses",
                  *[f"pts_{s}" for s in POINT_SOURCES], "pts_unexplained"]
    for col in count_cols:
        df[col] = df[col].fillna(0) if col in df else 0.0
    for col in ["return_rate", "haul_rate", "blank_rate", "ceiling", "volatility", "avg_non_appearance_points",
                "player_xg_total", "team_xg_total", "recent_minutes", "recent_xgi", "points_last_4"]:
        if col not in df:
            df[col] = np.nan

    df = df.copy()  # defragment after the many single-column inserts above

    # Value Added Per Million: points beyond the automatic appearance points,
    # per game actually played, divided by price. Plain points-per-million
    # rewards players just for being nailed-on starters; VAPM isolates returns.
    # Points per match: total points divided by the matches the club has played,
    # so weeks the player missed count as zero. On the 2025/26 backtest this
    # ranked players for the next 5 gameweeks about as well as the one-gameweek
    # projection (0.48 vs 0.51) while staying an observed fact rather than a
    # forecast. Per-90 rates scored 0.17, because they ignore whether a player
    # plays at all.
    df["points_per_match"] = safe_divide(df["total_points"], df["team_fixtures"])
    df["vapm"] = safe_divide(df["avg_non_appearance_points"], df["price"])
    df["start_rate"] = safe_divide(df["starts"], df["team_fixtures"])
    df["sixty_minute_rate"] = safe_divide(df["games_60"], df["starts"])
    df["clean_sheet_rate_60"] = safe_divide(df["clean_sheets"], df["games_60"])
    df["xg_share"] = safe_divide(df["player_xg_total"], df["team_xg_total"])
    df["recent_xgi_per_90"] = np.where(
        df["recent_minutes"] >= RECENT_FORM_MIN_MINUTES, df["recent_xgi"] * 90 / df["recent_minutes"], np.nan
    )
    df["xgi_trend"] = df["recent_xgi_per_90"] - df["xgi_per_90"]

    outfield = df["position"].isin(OUTFIELD_POSITIONS)
    df["defcon_hit_rate"] = safe_divide(df["defcon_hits"], df["games_played"]).where(outfield)
    df["defcon_near_miss_rate"] = safe_divide(df["defcon_near_misses"], df["games_played"]).where(outfield)
    position_totals = df[outfield].groupby("position")[["defcon_hits", "games_played"]].sum()
    position_rate = safe_divide(position_totals["defcon_hits"], position_totals["games_played"])
    df["defcon_hit_rate_adj"] = shrunk_rate(
        df["defcon_hits"], df["games_played"], df["position"].map(position_rate)
    ).where(outfield)
    df["defcon_points_per_90"] = per_90(df["pts_defcon"], minutes).where(outfield)
    df["save_points_per_90"] = per_90(df["pts_saves"], minutes).where(df["position"] == "GK")

    # --- Expected points: the shared model in transform/projection.py -------
    df = df.copy()
    by_id = df.set_index("id")
    inputs = model_inputs(player_gameweeks, by_id["position"], scoring, prices=by_id["price"])
    df["xpts_per_90"] = df["id"].map(xpts_per_90(inputs, scoring))
    df["luck_per_90"] = df["points_per_90"] - df["xpts_per_90"]
    df["play_prob"] = df["start_rate"].fillna(0.0) * df["availability"]
    first_event = int(upcoming_fixtures["window_start"].iloc[0]) if not upcoming_fixtures.empty else None
    per_fixture = project_fixtures(inputs, by_id["team"], by_id["availability"], upcoming_fixtures, team_ratings,
                                   scoring)
    df = df.join(summarize_projections(per_fixture, inputs, first_event), on="id")
    return df.drop(columns=["avg_non_appearance_points"])


def split_player_mart(players: pd.DataFrame, season: str) -> dict[str, pd.DataFrame]:
    """Split build_mart_players' one wide frame into the player tables of the
    contract. Every column must land in exactly one table (id in all of them),
    so a new metric cannot be dropped without notice."""
    from fpl_analytics import contract

    tables, placed = {}, {"id", *FROM_DIM_TEAM}
    for table in PLAYER_TABLES:
        names = [name for name, _ in contract.columns(table) if name != "season"]
        missing = [name for name in names if name not in players.columns]
        if missing:
            raise contract.SchemaError(f"{table} needs columns that build_mart_players does not make: {missing}")
        tables[table] = players[names].assign(season=season)
        placed.update(names)
    unplaced = [c for c in players.columns if c not in placed]
    if unplaced:
        raise contract.SchemaError(
            f"build_mart_players makes columns that no player table holds: {unplaced}. "
            "Add them to a table in schema.json and add 1 to its version."
        )
    return tables
