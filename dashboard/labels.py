"""Text the pages show for each player, made from the data at read time.

These were stored columns of mart_players. They are presentation, not data:
changing the wording should not need a pipeline run or a schema change.
"""

import numpy as np
import pandas as pd

from fpl_analytics.transform.teams import next_fixtures_label

STATUS_LABELS = {
    "a": "Available",
    "d": "Doubtful",
    "i": "Injured",
    "s": "Suspended",
    "u": "Unavailable",
    "n": "Not in squad",
}
_SET_PIECE_ROLES = [
    ("Pens", "penalties_order"),
    ("Corners", "corners_and_indirect_freekicks_order"),
    ("FKs", "direct_freekicks_order"),
]


def status_label(players: pd.DataFrame) -> pd.Series:
    """"Available", or the status with the chance of playing: "Doubtful 75%"."""
    label = players["status"].map(STATUS_LABELS).fillna("Unknown")
    chance = players["chance_of_playing_next_round"]
    doubtful = (players["status"] != "a") & chance.notna() & (chance > 0)
    return label.where(~doubtful, label + " " + chance.fillna(0).astype(int).astype(str) + "%")


def set_pieces(players: pd.DataFrame) -> pd.Series:
    """"Pens 1 · Corners 2", empty for a player with no set-piece role."""
    parts = [
        np.where(players[col].notna(), name + " " + players[col].fillna(0).astype(int).astype(str), "")
        for name, col in _SET_PIECE_ROLES
    ]
    joined = [" · ".join(p for p in row if p) for row in zip(*parts)]
    return pd.Series(joined, index=players.index, dtype=object)


def next_fixtures(players: pd.DataFrame, team_fixtures: pd.DataFrame) -> pd.Series:
    if team_fixtures.empty:
        return pd.Series("", index=players.index, dtype=object)
    return players["team"].map(next_fixtures_label(team_fixtures)).fillna("")


def add_display_columns(players: pd.DataFrame, team_fixtures: pd.DataFrame) -> pd.DataFrame:
    if players.empty:
        return players
    return players.assign(
        status_label=status_label(players),
        set_pieces=set_pieces(players),
        next_fixtures=next_fixtures(players, team_fixtures),
    )
