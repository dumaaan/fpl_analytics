import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import fpl_analytics.pipeline as pipeline
import fpl_analytics.refresh as refresh
from fpl_analytics.schedule import build_plist


@pytest.fixture
def tmp_data(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "PIPELINE_LOCK_PATH", tmp_path / ".pipeline.lock")
    monkeypatch.setattr(pipeline, "DATA_DIR", tmp_path)
    monkeypatch.setattr(refresh, "LOG_DIR", tmp_path / "logs")
    monkeypatch.setattr(refresh, "LAST_RUN_PATH", tmp_path / "logs" / "last_run.json")
    return tmp_path


def test_pipeline_lock_blocks_a_second_run(tmp_data):
    with pipeline.pipeline_lock():
        with pytest.raises(pipeline.PipelineBusy):
            with pipeline.pipeline_lock():
                pass
    with pipeline.pipeline_lock():  # released after the first run ends
        pass


def test_refresh_retries_then_succeeds_without_alert(tmp_data):
    calls, sleeps, alerts = [], [], []

    def flaky_run():
        calls.append(1)
        if len(calls) < 2:
            raise ConnectionError("FPL is down")
        print("pipeline done")

    record = refresh.run_refresh(run=flaky_run, sleep=sleeps.append, alert=lambda *a: alerts.append(a),
                                 attempts=3, retry_minutes=15)
    assert record["status"] == "success" and record["attempts"] == 2
    assert sleeps == [15 * 60] and alerts == []
    saved = json.loads((tmp_data / "logs" / "last_run.json").read_text())
    assert saved["status"] == "success"
    log = Path(record["log"]).read_text()
    assert "ConnectionError: FPL is down" in log and "pipeline done" in log


def test_refresh_alerts_after_the_last_failed_attempt(tmp_data):
    alerts = []

    def broken_run():
        raise ValueError("bad response")

    record = refresh.run_refresh(run=broken_run, sleep=lambda s: None, alert=lambda t, m: alerts.append(m),
                                 attempts=2)
    assert record["status"] == "failed" and record["attempts"] == 2
    assert "ValueError: bad response" in record["error"]
    assert len(alerts) == 1 and "previous data" in alerts[0]


def test_refresh_skips_when_another_run_holds_the_lock(tmp_data):
    def busy_run():
        raise pipeline.PipelineBusy("busy")

    record = refresh.run_refresh(run=busy_run, sleep=lambda s: None, alert=lambda *a: None)
    assert record["status"] == "skipped" and record["attempts"] == 1


def test_is_stale():
    now = datetime(2026, 9, 15, 12, tzinfo=timezone.utc)
    assert not refresh.is_stale(now - timedelta(hours=30), now, hours=36)
    assert refresh.is_stale(now - timedelta(hours=40), now, hours=36)
    assert refresh.is_stale(None, now)


def test_plist_runs_the_venv_script_daily_with_absolute_paths():
    plist = build_plist(Path("/venv/bin/fpl-refresh"), 18, 30)
    assert plist["ProgramArguments"] == ["/venv/bin/fpl-refresh"]
    assert plist["StartCalendarInterval"] == {"Hour": 18, "Minute": 30}
    assert Path(plist["WorkingDirectory"]).is_absolute()
    assert plist["RunAtLoad"] is False


def test_ensure_database_force_skips_the_age_check(tmp_path, monkeypatch):
    """A cached copy older than the code must be replaced at once, not after the TTL."""
    import fpl_analytics.datasource as ds

    monkeypatch.setattr(ds, "DATA_DIR", tmp_path)
    monkeypatch.setattr(ds, "DB_PATH", tmp_path / "fpl.duckdb")
    monkeypatch.setattr(ds, "SOURCE_STATE_PATH", tmp_path / ".db_source.json")
    (tmp_path / "fpl.duckdb").write_bytes(b"old")
    ds._write_state({"etag": "same",
                     "checked_at": datetime.now(timezone.utc).isoformat()})

    class FakeHTTP:
        def __init__(self):
            self.gets = 0

        def head(self, *a, **k):
            raise AssertionError("force must not ask the ETag question")

        def get(self, *a, **k):
            self.gets += 1
            return type("R", (), {"ok": True, "headers": {"ETag": "new"},
                                  "raise_for_status": lambda self: None,
                                  "iter_content": lambda self, chunk_size: [b"new"]})()

    http = FakeHTTP()
    assert ds.ensure_database(url="https://example.test/fpl.duckdb", session=http) == "fresh"
    assert http.gets == 0
    assert ds.ensure_database(url="https://example.test/fpl.duckdb", session=http, force=True) == "downloaded"
    assert http.gets == 1
    assert (tmp_path / "fpl.duckdb").read_bytes() == b"new"


def test_refresh_does_not_retry_a_schema_error(tmp_data):
    from fpl_analytics.contract import SchemaError

    calls, sleeps = [], []

    def schema_broken():
        calls.append(1)
        raise SchemaError("mart_players does not match")

    record = refresh.run_refresh(run=schema_broken, sleep=sleeps.append, alert=lambda *a: None, attempts=3)
    assert record["status"] == "failed" and len(calls) == 1 and sleeps == []
