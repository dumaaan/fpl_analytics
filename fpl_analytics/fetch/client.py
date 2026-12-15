import json
import time
from datetime import datetime, timezone

import requests

from fpl_analytics.config import RAW_DIR, RAW_SNAPSHOTS_TO_KEEP

# The FPL API refuses some requests that carry no browser-style User-Agent,
# which matters when the pipeline runs on a cloud server (GitHub Actions) or
# the hosted dashboard looks up a team.
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})


# Statuses that a later attempt can fix: rate limiting, and server errors.
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}
# The longest wait taken from a Retry-After header, so a bad header cannot stall the run.
MAX_RETRY_AFTER_SECONDS = 60.0


def _retry_after_seconds(response: requests.Response | None) -> float | None:
    if response is None:
        return None
    value = response.headers.get("Retry-After")
    try:
        return min(float(value), MAX_RETRY_AFTER_SECONDS) if value is not None else None
    except ValueError:
        return None  # an HTTP date: use the normal backoff


def fetch_json(url: str, retries: int = 3, backoff_seconds: float = 1.0,
               session: requests.Session | None = None, sleep=time.sleep) -> dict:
    """GET a URL as JSON. Retries network errors, rate limiting (429) and
    server errors (5xx) with exponential backoff, and waits as long as a
    Retry-After header asks. Other client errors (4xx, such as an unknown team
    ID) raise at once: a retry cannot fix them."""
    http = session or _session
    for attempt in range(retries + 1):
        try:
            response = http.get(url, timeout=15)
            response.raise_for_status()
            return response.json()
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status not in RETRYABLE_STATUSES or attempt == retries:
                raise
            wait = _retry_after_seconds(exc.response)
        except requests.RequestException:
            if attempt == retries:
                raise
            wait = None
        sleep(wait if wait is not None else backoff_seconds * 2 ** attempt)
    raise AssertionError("unreachable")


def save_raw_json(name: str, data: dict | list) -> None:
    """Save a raw API response for reproducibility and debugging."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = RAW_DIR / f"{stamp}_{name}.json"
    path.write_text(json.dumps(data))


def prune_raw_snapshots(keep: int = RAW_SNAPSHOTS_TO_KEEP) -> None:
    """Keep only the newest `keep` snapshots of each response type."""
    by_name: dict[str, list] = {}
    for path in RAW_DIR.glob("*_*.json"):
        name = path.stem.split("_", 1)[1]
        by_name.setdefault(name, []).append(path)
    for paths in by_name.values():
        for old in sorted(paths, reverse=True)[keep:]:
            old.unlink()
