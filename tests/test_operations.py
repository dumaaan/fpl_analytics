from datetime import datetime, timedelta, timezone

import pytest

import fpl_analytics.pipeline as pipeline
from dashboard.common import is_stale


@pytest.fixture
def tmp_data(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "PIPELINE_LOCK_PATH", tmp_path / ".pipeline.lock")
    monkeypatch.setattr(pipeline, "DATA_DIR", tmp_path)
    return tmp_path


def test_pipeline_lock_blocks_a_second_run(tmp_data):
    with pipeline.pipeline_lock():
        with pytest.raises(pipeline.PipelineBusy):
            with pipeline.pipeline_lock():
                pass
    with pipeline.pipeline_lock():  # released after the first run ends
        pass


def test_is_stale():
    now = datetime(2026, 9, 15, 12, tzinfo=timezone.utc)
    assert not is_stale(now - timedelta(hours=30), now, hours=36)
    assert is_stale(now - timedelta(hours=40), now, hours=36)
    assert is_stale(None, now)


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
