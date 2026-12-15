from datetime import datetime, timezone

import pytest

from fpl_analytics.storage import (
    BOOTSTRAP,
    ELEMENT_SUMMARY,
    FIXTURES,
    MANIFEST,
    RawStore,
    season_of,
)

T0 = datetime(2026, 12, 15, 9, 30, 2, tzinfo=timezone.utc)


def _write_run(store, started=T0, season="2026-27"):
    writer = store.begin_run(season, started, unique=True)
    writer.put_json(BOOTSTRAP, {"events": []})
    writer.put_json(FIXTURES, [{"id": 1}])
    writer.put_jsonl(ELEMENT_SUMMARY, [{"player_id": 2, "response": {"history": []}}])
    return writer.commit(source="test")


@pytest.mark.parametrize("first_deadline, season", [
    ("2026-08-14T17:30:00Z", "2026-27"),
    ("2027-01-03T11:00:00Z", "2026-27"),  # a deadline in January belongs to the season that began before
    ("2029-08-10T17:30:00Z", "2029-30"),
])
def test_season_of(first_deadline, season):
    later = first_deadline.replace(first_deadline[:4], str(int(first_deadline[:4]) + 1), 1)
    events = [{"deadline_time": later}, {"deadline_time": first_deadline}, {"deadline_time": None}]
    assert season_of(events) == season


def test_a_run_is_written_compressed_and_read_back(tmp_path):
    store = RawStore(tmp_path)
    run = _write_run(store)
    assert run.path == tmp_path / "season=2026-27" / "date=2026-12-15" / "run=20261215T093002Z"
    assert run.read_json(FIXTURES) == [{"id": 1}]
    assert run.read_jsonl(ELEMENT_SUMMARY) == [{"player_id": 2, "response": {"history": []}}]
    assert run.manifest()["files"] == {BOOTSTRAP: 1, FIXTURES: 1, ELEMENT_SUMMARY: 1}
    assert (run.path / BOOTSTRAP).read_bytes()[:2] == b"\x1f\x8b"  # gzip


def test_find_by_latest_date_or_stamp(tmp_path):
    store = RawStore(tmp_path)
    first = _write_run(store, T0)
    second = _write_run(store, T0.replace(hour=18))
    third = _write_run(store, T0.replace(day=16))
    assert store.find("latest") == third
    assert store.find("2026-12-15") == second  # that day's last run
    assert store.find(first.stamp) == first
    with pytest.raises(FileNotFoundError):
        store.find("2026-11-01")


def test_a_taken_stamp_moves_forward_or_raises(tmp_path):
    store = RawStore(tmp_path)
    a, b = _write_run(store), _write_run(store)
    assert (a.stamp, b.stamp) == ("20261215T093002Z", "20261215T093003Z")
    with pytest.raises(FileExistsError):
        store.begin_run("2026-27", T0)


def test_an_unfinished_or_aborted_run_is_never_listed(tmp_path):
    store = RawStore(tmp_path)
    writer = store.begin_run("2026-27", T0)
    writer.put_json(BOOTSTRAP, {})
    assert store.runs() == []
    with pytest.raises(ValueError, match="without"):
        writer.commit()  # fixtures and element_summary are missing
    writer.abort()
    assert store.runs() == [] and not list(tmp_path.rglob("*.tmp"))
    with pytest.raises(FileNotFoundError, match="No raw runs"):
        store.find()


def test_a_folder_without_a_manifest_is_ignored(tmp_path):
    store = RawStore(tmp_path)
    run = _write_run(store)
    (run.path / MANIFEST).unlink()
    assert store.runs() == []
