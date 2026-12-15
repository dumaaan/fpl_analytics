"""Views over the player tables, for readers that want one wide row per player.

`mart_players` joins dim_player, fct_player_market, fct_player_season,
fct_player_projection and dim_team back into the one-row-per-player shape
the dashboard and the backtest read. Its columns are listed under "views" in
schema.json; the SQL is generated from that list, so the two cannot differ.
"""

import duckdb

from fpl_analytics import contract

_SOURCES = [("d", "dim_player"), ("m", "fct_player_market"), ("s", "fct_player_season"),
            ("p", "fct_player_projection")]
_FROM_TEAM = {"team_name": "t.name", "team_short": "t.short_name"}


def mart_players_sql() -> str:
    owners = {}
    for alias, table in _SOURCES:
        for name, _ in contract.columns(table):
            owners.setdefault(name, f"{alias}.{name}")
    owners.update(_FROM_TEAM)
    missing = [name for name, _ in contract.columns("mart_players") if name not in owners]
    if missing:
        raise contract.SchemaError(f"The mart_players view lists columns no player table holds: {missing}")
    select = ",\n  ".join(f'{owners[name]} AS "{name}"' for name, _ in contract.columns("mart_players"))
    return (f"SELECT\n  {select}\nFROM dim_player d\n"
            "JOIN fct_player_market m USING (id)\n"
            "JOIN fct_player_season s USING (id)\n"
            "JOIN fct_player_projection p USING (id)\n"
            "LEFT JOIN dim_team t ON t.id = d.team")


def create_views(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(f"CREATE OR REPLACE VIEW mart_players AS {mart_players_sql()}")
