from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable

from fpl_analytics.config import ELEMENT_SUMMARY_URL, PLAYER_HISTORY_MAX_WORKERS
from fpl_analytics.fetch.client import fetch_json, save_raw_json


class IncompleteFetchError(RuntimeError):
    """Some players' history could not be fetched. A run without them would
    silently drop those players from every table, so the run stops instead."""

    def __init__(self, failures: dict[int, str], total: int):
        self.failures = failures
        sample = ", ".join(f"{pid} ({err})" for pid, err in list(failures.items())[:5])
        super().__init__(f"Could not fetch gameweek history for {len(failures)} of {total} players: {sample}")


def _fetch_one(player_id: int) -> list[dict]:
    data = fetch_json(ELEMENT_SUMMARY_URL.format(player_id=player_id))
    history = data.get("history")
    if not isinstance(history, list):
        raise ValueError("the response has no history list")
    return history


def fetch_all_player_history(
    player_ids: list[int],
    fetch_one: Callable[[int], list[dict]] = _fetch_one,
    max_workers: int = PLAYER_HISTORY_MAX_WORKERS,
) -> dict[int, list[dict]]:
    """Fetch this-season gameweek history for every player.

    One API call per player, run concurrently with a small worker pool. Players
    that fail get one more try, one at a time, after the pool ends (the usual
    cause is rate limiting under load). If any player still fails, raise
    IncompleteFetchError. Returns {player_id: [gameweek_row, ...]}.
    """
    history_by_player: dict[int, list[dict]] = {}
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
                print(f"  Fetched player history: {completed}/{total}")

    if failures:
        print(f"  Trying {len(failures)} failed player(s) again, one at a time...")
        for player_id in sorted(failures):
            try:
                history_by_player[player_id] = fetch_one(player_id)
                del failures[player_id]
            except Exception as exc:  # noqa: BLE001 - reported in IncompleteFetchError
                failures[player_id] = f"{type(exc).__name__}: {exc}"
    if failures:
        raise IncompleteFetchError(failures, total)

    save_raw_json("player_history", {str(k): v for k, v in history_by_player.items()})
    return history_by_player
