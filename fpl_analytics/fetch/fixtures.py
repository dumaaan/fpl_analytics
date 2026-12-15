from fpl_analytics.config import FIXTURES_URL
from fpl_analytics.fetch.client import fetch_json


def fetch_fixtures() -> list[dict]:
    """Every fixture this season, with difficulty ratings."""
    return fetch_json(FIXTURES_URL)
