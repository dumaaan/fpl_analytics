# FPL Analytics

**[Open the dashboard](https://fplanalytics-dumaan.streamlit.app)**

A Fantasy Premier League tool that answers three questions each week: who to buy,
who to sell, and who to captain. It builds its own data from the FPL API, rates
every player, and reads your squad from your team ID.

The data rebuilds itself every day, so the site is current without anyone
touching it.

## The pages

**Gameweek.** The next deadline, last gameweek's average and top score, the best
five picks in each position, tonight's likely price changes, and the most
transferred players.

**My team.** Enter your FPL team ID, the number after `/entry/` in the address
of your Points page. The page reads your squad, bank, transfers and chips from
FPL's public API. It never asks for a password. It then shows:

- one recommended move: save the transfer, or make one or two, with the gain, any
  hit, and the bank afterwards;
- a Keep, Watch or Sell rating for every player, with the reason;
- the best replacements you can afford for any player you pick;
- the lineup, captain and bench order for the next gameweek.

Transfers you have already made can be typed in, because FPL keeps them private
until the next deadline. The page checks each one is legal, shows what it changed
over the next one, three and five gameweeks, and compares it with the best move
available at the time. Plan over three or five gameweeks. One gameweek is mostly
noise.

**Goalkeepers, Defenders, Midfielders, Forwards.** One page each, all built the
same way:

- a sentence that answers the page, then every rated player as a dot on one
  shared scale;
- a sortable table of seven columns, with a switch for every other metric. Select
  a row to open that player;
- two charts splitting points into what a player earns and what he is given, and
  a scatter of the position's two key rates.

**Player detail.** A percentile profile against the position, the next five
fixtures, points per gameweek split by source, minutes, cumulative goals against
xG, price and ownership. Pick a second player to compare the two.

**Fixture planner.** Each team's next three, five or eight gameweeks, rated by
clean-sheet chance, goal threat, or FPL's own difficulty.

Price, minutes, team and availability filters apply on every page.

## The numbers

**Points per match** is the headline. It is total points divided by the matches
the club has played, so weeks a player missed count as zero. It covers how well
he plays and how often he plays, in one observed number.

It was chosen by measurement, not taste. Tested on 2025/26, ranking players for
the next five gameweeks:

| Metric | Ranking |
| --- | --- |
| Projection, next 5 gameweeks | 0.54 |
| Projection, next gameweek | 0.51 |
| Share of minutes played | 0.49 |
| **Points per match** | **0.48** |
| Form, last 4 | 0.47 |
| Points per 90 | 0.17 |

Per-90 rates rank players barely better than chance, because they ignore whether
a player appears at all. Points per match stays within five percent of a forecast
while remaining a fact.

**Expected points (xPts)** is the forecast, used where a forecast is needed, such
as rating a transfer. It combines a player's per-90 xG, xA, xG conceded, saves,
DefCon rate, bonus and cards with the scoring for his position.

- *Minutes:* the chance of a 60-minute match, the chance of a substitute
  appearance, and expected minutes, from the club's recent matches.
- *Rates:* season rates pulled toward the position average, as if the player had
  900 extra minutes at that average. A player with 300 minutes moves a lot. One
  with 3,000 minutes barely moves.
- *Fixtures:* each team's attack and defence is its xG for and against per match,
  shrunk toward a prior from FPL difficulty. Clean-sheet chance is
  `exp(−projected goals against)`.

**Scoring rules** come from the API, so the metrics follow rule changes. The
pipeline rebuilds every player's points from those rules and warns if a match
does not add up.

**Per-90 rates are empty below 180 minutes.** A small sample shows as missing
rather than as zero.

### How the advisor decides

- A squad is scored by its best legal lineup: the eleven starters, the captain
  counted twice, and the bench at ten percent. A swap between two bench players
  therefore gains almost nothing.
- For each player it tries the strongest affordable replacements in the same
  position, within the bank plus selling price, the three-per-club limit, and a
  75 percent chance of playing.
- Every transfer beyond the free ones costs four points. A move is recommended
  only when it gains at least half a point per gameweek after the hit. A second
  transfer must earn that much again.

## How it stays current

```
GitHub Actions, daily at 09:30 UTC
  builds the data  ->  publishes fpl.duckdb to the data-latest release
                                |
the hosted dashboard  <---------+  downloads it, then re-checks every 30 minutes
```

The job also runs whenever the pipeline code changes, so new data follows new
code within minutes. Run it by hand from the repository's Actions tab.

## Working on it

```bash
poetry install
poetry run fpl-pipeline      # build data/fpl.duckdb from the FPL API
poetry run fpl-dashboard     # open the app at localhost:8501
poetry run pytest
```

The pipeline makes one API call per player, so it takes a few minutes. The
dashboard reads the local file when `FPL_DB_URL` is unset, and the published one
when it is set.

`poetry run fpl-publish` uploads the local database to the release, if GitHub
Actions is ever unable to reach the FPL API.

**The pipeline replaces the database only when the new data passes its checks.**
If one check fails, the run stops and the previous database stays in place:

- Every player's history must download. A player that still fails after the
  retries stops the run, so no player is silently missing.
- Keys must be unique and complete, and every reference must point to a row
  that exists (each match to a fixture, each fixture to a team).
- Row counts must not fall more than 5% below the previous successful run of
  the same season.
- Every table must match `fpl_analytics/schema.json`, column for column and
  type for type. When you add, remove or rename a column, update that file and
  add 1 to its `version`. The dashboard compares this version with the version
  in the database, so it can tell when the data comes from older code.

Each successful run adds a row to `data_refresh_log`, with row counts, the
season, the schema version and the git commit that built the data.

## Checking the model

```bash
poetry run fpl-backtest --season 2025-26
```

Rebuilds the projections for each past gameweek using only the matches before
that deadline, compares them with what happened, and replays a season of transfer
decisions under FPL's rules. It writes a report to `data/backtest/`. Past-season
files go in `data/external/<season>/` in the layout of
[vaastav/Fantasy-Premier-League](https://github.com/vaastav/Fantasy-Premier-League);
that repository states no licence, so keep them for personal use.

## Data

`data/fpl.duckdb` holds the teams, fixtures and gameweeks, one row per player per
match, each team's ratings and upcoming fixtures, and one row per player carrying
every derived metric. Each run replaces the tables in full, because the FPL API
returns complete current state rather than changes.
