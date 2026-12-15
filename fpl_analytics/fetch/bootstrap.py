from fpl_analytics.api import BOOTSTRAP_STATIC_URL
from fpl_analytics.fetch.client import fetch_json


def fetch_bootstrap_static() -> dict:
    """Players (elements), teams, gameweeks and scoring rules, in one call."""
    return fetch_json(BOOTSTRAP_STATIC_URL)
