"""This project's analysis and model choices. Each one is a judgement, often
set with the backtest; the comment says why it has its value."""

# A "near miss" is a match that ends within this many defensive actions of
# the DefCon threshold.
DEFCON_NEAR_MISS_WINDOW = 2

# Below this many minutes, "per 90" rates are extrapolated from too small a
# sample to mean anything (a single-minute cameo where a player makes one
# tackle "projects" to 90 defensive contributions per 90). 2 full matches.
# Lowered from 270 early in 2026/27: the projection model pulls small samples
# toward the position average, and on the 2025/26 backtest its projections
# for players with 180-269 minutes had the lowest error of the methods tested
# (1.88 points vs 2.03 for recent form, GW3-10).
MIN_MINUTES_FOR_PER_90 = 180

# Rates from a few games are noisy (one good game moves a 3-game hit rate from
# 33% to 67%). Shrunk rates add this many "average" games for the position:
# (hits + k * position_rate) / (games + k). Strong in GW4, negligible by GW20.
SHRINK_PRIOR_GAMES = 4

HAUL_POINTS = 10
BLANK_POINTS = 2
RECENT_FORM_GWS = 4
RECENT_FORM_MIN_MINUTES = 180

# Fixture model: typical Premier League goals per team per match, used only
# as the scale when no match has finished yet. Home sides score about 10%
# more than their average and away sides about 10% less.
LEAGUE_AVG_GOALS_FALLBACK = 1.4
HOME_ADVANTAGE = 1.1
FIXTURE_HORIZON_GWS = 8

# Team advisor. Bench players score only through automatic substitutions, so a
# bench player's projected points count at this fraction of a starter's.
BENCH_WEIGHT = 0.1
# A transfer is worth recommending when it gains at least this many
# projected points per gameweek in the horizon, after any hit.
MIN_GAIN_PER_GW = 0.5

# The dashboard warns when the newest data is older than this. The refresh
# runs daily, and GitHub may start a scheduled run up to an hour late.
STALE_DATA_HOURS = 36
