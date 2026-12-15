"""FPL's game rules: facts about the game, not choices of this project.
Change them only when FPL changes the game."""

POSITION_BY_ELEMENT_TYPE = {1: "GK", 2: "DEF", 3: "MID", 4: "FWD"}
OUTFIELD_POSITIONS = ["DEF", "MID", "FWD"]

# game_config.scoring in bootstrap-static keys per-position values by these
# names ("GKP", not "GK").
SCORING_POSITION_KEYS = {"GK": "GKP", "DEF": "DEF", "MID": "MID", "FWD": "FWD"}

# Scoring steps that game_config.scoring does not state: its "saves" value is
# awarded per 3 saves, and its "goals_conceded" value per 2 goals conceded.
SAVES_PER_SAVE_POINT = 3
GOALS_CONCEDED_PER_DEDUCTION = 2

# Defensive Contribution (DefCon), unchanged for 2026/27. Defenders need 10+
# clearances, blocks, interceptions and tackles (CBIT) in a match; midfielders
# and forwards need 12+ including ball recoveries (CBIRT). The API's
# per-match "defensive_contribution" field already holds the right total for
# each position. Goalkeepers are not eligible.
DEFCON_THRESHOLDS = {"DEF": 10, "MID": 12, "FWD": 12}

# Squad rules: 3 players per club at most, 5 saved free transfers at most,
# 4 points for each extra transfer.
MAX_PLAYERS_PER_TEAM = 3
MAX_FREE_TRANSFERS = 5
TRANSFER_HIT_COST = 4
# Valid formations as (DEF, MID, FWD); every XI also has 1 goalkeeper.
FORMATIONS = [(3, 4, 3), (3, 5, 2), (4, 3, 3), (4, 4, 2), (4, 5, 1), (5, 2, 3), (5, 3, 2), (5, 4, 1)]
