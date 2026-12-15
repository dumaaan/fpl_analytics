import pytest
import requests

import fpl_analytics.fetch.player_history as player_history
from fpl_analytics.fetch.client import MAX_RETRY_AFTER_SECONDS, fetch_json
from fpl_analytics.fetch.player_history import IncompleteFetchError, fetch_all_player_history


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None, headers: dict | None = None):
        self.status_code = status
        self.body = body or {}
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}", response=self)

    def json(self):
        return self.body


class FakeSession:
    """Returns the given responses in order; an exception in the list is raised."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, timeout):
        self.calls += 1
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_429_is_retried_and_retry_after_is_followed():
    sleeps = []
    http = FakeSession(FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, {"ok": 1}))
    assert fetch_json("u", session=http, sleep=sleeps.append) == {"ok": 1}
    assert http.calls == 2 and sleeps == [7.0]


def test_retry_after_is_capped():
    sleeps = []
    http = FakeSession(FakeResponse(429, headers={"Retry-After": "3600"}), FakeResponse(200, {}))
    fetch_json("u", session=http, sleep=sleeps.append)
    assert sleeps == [MAX_RETRY_AFTER_SECONDS]


def test_server_errors_and_network_errors_back_off_exponentially():
    sleeps = []
    http = FakeSession(FakeResponse(503), requests.ConnectionError("down"), FakeResponse(502), FakeResponse(200, {}))
    fetch_json("u", session=http, sleep=sleeps.append, backoff_seconds=1.0)
    assert sleeps == [1.0, 2.0, 4.0]


def test_404_is_not_retried():
    sleeps = []
    http = FakeSession(FakeResponse(404), FakeResponse(200, {}))
    with pytest.raises(requests.HTTPError):
        fetch_json("u", session=http, sleep=sleeps.append)
    assert http.calls == 1 and sleeps == []


def test_gives_up_after_the_last_retry():
    http = FakeSession(*[FakeResponse(429)] * 4)
    with pytest.raises(requests.HTTPError):
        fetch_json("u", retries=3, session=http, sleep=lambda s: None)
    assert http.calls == 4


def test_a_player_that_fails_once_is_fetched_again():
    calls = {}

    def flaky(pid):
        calls[pid] = calls.get(pid, 0) + 1
        if pid == 2 and calls[pid] == 1:
            raise requests.HTTPError("429")
        return {"history": [{"round": 1, "element": pid}], "history_past": []}

    result = fetch_all_player_history([1, 2, 3], fetch_one=flaky, max_workers=2)
    assert sorted(result) == [1, 2, 3] and calls[2] == 2
    assert result[2]["history"] == [{"round": 1, "element": 2}]


def test_a_player_that_keeps_failing_stops_the_run():
    def broken(pid):
        if pid == 2:
            raise requests.HTTPError("429 Too Many Requests")
        return {"history": []}

    with pytest.raises(IncompleteFetchError) as err:
        fetch_all_player_history([1, 2, 3], fetch_one=broken, max_workers=2)
    assert list(err.value.failures) == [2]
    assert "1 of 3 players" in str(err.value)


def test_the_whole_response_is_kept(monkeypatch):
    response = {"history": [], "history_past": [{"season_name": "2025/26"}], "fixtures": []}
    monkeypatch.setattr(player_history, "fetch_json", lambda url: response)
    assert fetch_all_player_history([1], max_workers=1) == {1: response}


def test_a_response_without_history_is_a_failure(monkeypatch):
    monkeypatch.setattr(player_history, "fetch_json", lambda url: {"fixtures": []})
    with pytest.raises(IncompleteFetchError):
        fetch_all_player_history([1], max_workers=1)
