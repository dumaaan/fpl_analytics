import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable

from fpl_analytics.api import ELEMENT_SUMMARY_URL, PLAYER_HISTORY_MAX_WORKERS
from fpl_analytics.fetch.client import fetch_json

log = logging.getLogger(__name__)


class IncompleteFetchError(RuntimeError):
    """Some players' element-summary could not be fetched. A run without them would
    silently drop those players from every table, so the run stops instead."""

    def __init__(self, failures: dict[int, str], total: int):
        self.failures = failures
        sample = ", ".join(f"{pid} ({err})" for pid, err in list(failures.items())[:5])
        super().__init__(f"Could not fetch gameweek history for {len(failures)} of {total} players: {sample}")


def _fetch_one(player_id: int) -> dict:
    """The whole element-summary response: this season's matches (history),
    past seasons' totals (history_past) and upcoming fixtures."""
    data = fetch_json(ELEMENT_SUMMARY_URL.format(player_id=player_id))
    if not isinstance(data, dict) or not isinstance(data.get("history"), list):
        raise ValueError("the response has no history list")
    return data


def fetch_all_player_history(
    player_ids: list[int],
    fetch_one: Callable[[int], dict] = _fetch_one,
    max_workers: int = PLAYER_HISTORY_MAX_WORKERS,
) -> dict[int, dict]:
    """Fetch every player's element-summary response.

    One API call per player, run concurrently with a small worker pool. Players
    that fail get one more try, one at a time, after the pool ends (the usual
    cause is rate limiting under load). If any player still fails, raise
    IncompleteFetchError. Returns {player_id: response}.
    """
    history_by_player: dict[int, dict] = {}
    failures: dict[int, str] = {}
    total = len(player_ids)
    completed = 0

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fetch_one, pid): pid for pid in player_ids}
        for future in as_completed(futures):
            player_id = futures[future]
            try:
                history_by_player[player_id] = future.result()
            except Exception as exc:  # noqa: BLE001 - tried again below
                failures[player_id] = f"{type(exc).__name__}: {exc}"
            completed += 1
            if completed % 50 == 0 or completed == total:
                log.debug("Fetched %d/%d players", completed, total)

    if failures:
        log.warning("Trying %d failed player(s) again, one at a time", len(failures))
        for player_id in sorted(failures):
            try:
                history_by_player[player_id] = fetch_one(player_id)
                del failures[player_id]
            except Exception as exc:  # noqa: BLE001 - reported in IncompleteFetchError
                failures[player_id] = f"{type(exc).__name__}: {exc}"
    if failures:
        raise IncompleteFetchError(failures, total)
    return history_by_player
