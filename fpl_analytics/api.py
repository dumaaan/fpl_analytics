"""The FPL API endpoints the project reads. None of them needs a login."""

FPL_BASE_URL = "https://fantasy.premierleague.com/api"
BOOTSTRAP_STATIC_URL = f"{FPL_BASE_URL}/bootstrap-static/"
FIXTURES_URL = f"{FPL_BASE_URL}/fixtures/"
ELEMENT_SUMMARY_URL = f"{FPL_BASE_URL}/element-summary/{{player_id}}/"
ENTRY_URL = f"{FPL_BASE_URL}/entry/{{team_id}}/"
ENTRY_PICKS_URL = f"{FPL_BASE_URL}/entry/{{team_id}}/event/{{event}}/picks/"
ENTRY_TRANSFERS_URL = f"{FPL_BASE_URL}/entry/{{team_id}}/transfers/"
ENTRY_HISTORY_URL = f"{FPL_BASE_URL}/entry/{{team_id}}/history/"

# Parallel element-summary requests: one per player, about 700 a run.
PLAYER_HISTORY_MAX_WORKERS = 15
