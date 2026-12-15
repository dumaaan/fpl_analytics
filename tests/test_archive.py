import io
import tarfile
from datetime import datetime, timezone
from pathlib import Path

import pytest

import fpl_analytics.archive as archive
from fpl_analytics.storage import BOOTSTRAP, ELEMENT_SUMMARY, FIXTURES, RawStore

T0 = datetime(2026, 12, 15, 9, 30, 2, tzinfo=timezone.utc)


def _run(store, started=T0):
    writer = store.begin_run("2026-27", started, unique=True)
    writer.put_json(BOOTSTRAP, {"events": [], "elements": [1, 2]})
    writer.put_json(FIXTURES, [{"id": 1}])
    writer.put_jsonl(ELEMENT_SUMMARY, [{"player_id": 2, "response": {"history": []}}])
    return writer.commit(source="test")


class FakeGitHub:
    """Releases as {tag: {asset name: bytes}}; replaces the gh-backed functions."""

    def __init__(self, monkeypatch):
        self.releases: dict[str, dict[str, bytes]] = {}
        gh = archive.github
        monkeypatch.setattr(gh, "release_tags", lambda prefix: sorted(t for t in self.releases if t.startswith(prefix)))
        monkeypatch.setattr(gh, "asset_names", lambda tag: list(self.releases[tag]))
        monkeypatch.setattr(gh, "ensure_release", lambda tag, title, notes: self.releases.setdefault(tag, {}))
        monkeypatch.setattr(gh, "gh", self.gh)

    def gh(self, *args, check=True):
        if args[:2] == ("release", "upload"):
            tag, path = args[2], Path(args[3])
            assert "--clobber" not in args
            assert path.name not in self.releases[tag], "an asset must never be replaced"
            self.releases[tag][path.name] = path.read_bytes()
        elif args[:2] == ("release", "download"):
            tag, name, folder = args[2], args[args.index("--pattern") + 1], Path(args[args.index("--dir") + 1])
            (folder / name).write_bytes(self.releases[tag][name])
        else:
            raise AssertionError(f"unexpected gh call {args}")


def test_pack_and_unpack_give_back_the_same_run(tmp_path):
    source, target = RawStore(tmp_path / "a"), RawStore(tmp_path / "b")
    run = _run(source)
    packed = archive.pack(run, tmp_path)
    assert packed.name == "2026-27_20261215T093002Z.tar"
    restored = archive.unpack(packed, target)
    assert restored.path.relative_to(target.root) == run.path.relative_to(source.root)
    for name in [BOOTSTRAP, FIXTURES, ELEMENT_SUMMARY, "_manifest.json"]:
        assert (restored.path / name).read_bytes() == (run.path / name).read_bytes()
    assert target.runs() == [restored]


def _tar_with(path: Path, members: dict[str, bytes]) -> Path:
    with tarfile.open(path, "w") as tar:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return path


@pytest.mark.parametrize("member", [
    "../../etc/evil",                                                     # escapes the store
    "season=2026-27/date=2026-12-15/run=20261215T093002Z/../../x",        # escapes the run
    "season=2025-26/date=2026-12-15/run=20261215T093002Z/_manifest.json",  # not the run its name says
])
def test_an_archive_with_an_unexpected_path_is_refused(tmp_path, member):
    bad = _tar_with(tmp_path / "2026-27_20261215T093002Z.tar", {member: b"{}"})
    with pytest.raises(ValueError, match="unexpected entry"):
        archive.unpack(bad, RawStore(tmp_path / "store"))
    assert not (tmp_path / "etc").exists()


def test_an_archive_without_a_manifest_is_refused(tmp_path):
    root = "season=2026-27/date=2026-12-15/run=20261215T093002Z"
    bad = _tar_with(tmp_path / "2026-27_20261215T093002Z.tar", {f"{root}/{FIXTURES}": b"x"})
    with pytest.raises(ValueError, match="no manifest"):
        archive.unpack(bad, RawStore(tmp_path / "store"))
    assert RawStore(tmp_path / "store").runs() == []


def test_push_uploads_each_run_once_to_its_month(tmp_path, monkeypatch):
    fake = FakeGitHub(monkeypatch)
    store = RawStore(tmp_path)
    _run(store, T0)
    _run(store, T0.replace(day=31, month=12))
    _run(store, T0.replace(year=2027, month=1, day=2))
    assert len(archive.push(store)) == 3
    assert {tag: sorted(assets) for tag, assets in fake.releases.items()} == {
        "raw-2026-12": ["2026-27_20261215T093002Z.tar", "2026-27_20261231T093002Z.tar"],
        "raw-2027-01": ["2026-27_20270102T093002Z.tar"],
    }
    assert archive.push(store) == []  # nothing new: nothing uploaded


def test_pull_downloads_only_missing_runs(tmp_path, monkeypatch):
    FakeGitHub(monkeypatch)
    machine_a = RawStore(tmp_path / "a")
    for day in (13, 14, 15):
        _run(machine_a, T0.replace(day=day))
    archive.push(machine_a)

    machine_b = RawStore(tmp_path / "b")
    _run(machine_b, T0.replace(day=15))  # already has one
    pulled = archive.pull(machine_b)
    assert sorted(r.stamp for r in pulled) == ["20261213T093002Z", "20261214T093002Z"]
    assert [r.stamp for r in machine_b.runs()] == [r.stamp for r in machine_a.runs()]
    assert archive.pull(machine_b, month="2026-11") == []
