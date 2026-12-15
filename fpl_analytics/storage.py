"""The raw store: every API response the pipeline fetched, kept for good.

FPL's API gives only the current state. A price, an injury note or an
ownership figure that was not saved on the day is gone. So the pipeline saves
each run's responses here before it builds anything, never changes them and
never deletes them, and builds the database from what it saved. Any past run
can be built again with `fpl-pipeline --from-raw`.

Layout, one folder per run, partitioned by season and date:

    data/raw/season=2026-27/date=2026-12-15/run=20261215T093002Z/
        bootstrap_static.json.gz
        fixtures.json.gz
        element_summary.jsonl.gz     one line per player: {"player_id", "response"}
        _manifest.json               written last: the run is complete

A run is written to a temporary folder and renamed into place when complete,
so a reader never sees half a run. Only runs with a manifest are listed.

The store is local files. A remote backend (object storage) can implement the
same methods later; nothing outside this module knows the layout.
"""

import gzip
import json
import os
import re
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

from fpl_analytics.config import RAW_DIR

BOOTSTRAP = "bootstrap_static.json.gz"
FIXTURES = "fixtures.json.gz"
ELEMENT_SUMMARY = "element_summary.jsonl.gz"
MANIFEST = "_manifest.json"
REQUIRED_FILES = (BOOTSTRAP, FIXTURES, ELEMENT_SUMMARY)
STAMP_FORMAT = "%Y%m%dT%H%M%SZ"

_RUN_DIR = re.compile(r"^season=(?P<season>[^/]+)/date=(?P<date>\d{4}-\d{2}-\d{2})/run=(?P<stamp>\d{8}T\d{6}Z)$")


def season_of(events: list[dict]) -> str:
    """"2026-27" from the first gameweek deadline in bootstrap-static's events.
    A season starts in August, so a deadline before July belongs to the season
    that started the year before."""
    deadlines = [e["deadline_time"] for e in events if e.get("deadline_time")]
    if not deadlines:
        raise ValueError("bootstrap-static has no gameweek deadlines: cannot tell the season")
    first = datetime.fromisoformat(min(deadlines).replace("Z", "+00:00"))
    year = first.year if first.month >= 7 else first.year - 1
    return f"{year}-{(year + 1) % 100:02d}"


@dataclass(frozen=True)
class RawRun:
    season: str
    date: str  # YYYY-MM-DD, UTC
    stamp: str  # YYYYMMDDTHHMMSSZ, UTC
    path: Path

    def file(self, name: str) -> Path:
        return self.path / name

    def manifest(self) -> dict:
        return json.loads(self.file(MANIFEST).read_text())

    def read_json(self, name: str):
        with gzip.open(self.file(name), "rt", encoding="utf-8") as handle:
            return json.load(handle)

    def read_jsonl(self, name: str) -> list[dict]:
        with gzip.open(self.file(name), "rt", encoding="utf-8") as handle:
            return [json.loads(line) for line in handle if line.strip()]


class RunWriter:
    """Writes one run into a temporary folder; `commit` makes it visible."""

    def __init__(self, store: "RawStore", season: str, started: datetime):
        self.store = store
        stamp = started.astimezone(timezone.utc).strftime(STAMP_FORMAT)
        date = started.astimezone(timezone.utc).strftime("%Y-%m-%d")
        self.final = store.root / f"season={season}" / f"date={date}" / f"run={stamp}"
        if self.final.exists():
            raise FileExistsError(f"A raw run already exists at {self.final}")
        self.tmp = self.final.with_name(self.final.name + ".tmp")
        shutil.rmtree(self.tmp, ignore_errors=True)
        self.tmp.mkdir(parents=True)
        self.run = RawRun(season, date, stamp, self.final)
        self.files: dict[str, int] = {}

    def put_json(self, name: str, data) -> None:
        with gzip.open(self.tmp / name, "wt", encoding="utf-8") as handle:
            json.dump(data, handle, separators=(",", ":"))
        self.files[name] = 1

    def put_jsonl(self, name: str, rows: Iterable[dict]) -> None:
        count = 0
        with gzip.open(self.tmp / name, "wt", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, separators=(",", ":")) + "\n")
                count += 1
        self.files[name] = count

    def commit(self, **meta) -> RawRun:
        missing = [name for name in REQUIRED_FILES if name not in self.files]
        if missing:
            raise ValueError(f"Cannot commit a raw run without {missing}")
        manifest = {"season": self.run.season, "stamp": self.run.stamp, "files": self.files,
                    "committed_at": datetime.now(timezone.utc).isoformat(), **meta}
        (self.tmp / MANIFEST).write_text(json.dumps(manifest, indent=2))
        os.replace(self.tmp, self.final)
        return self.run

    def abort(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)


class RawStore:
    def __init__(self, root: Path = RAW_DIR):
        self.root = Path(root)

    def begin_run(self, season: str, started: datetime, unique: bool = False) -> RunWriter:
        """Start writing a run stamped `started`. With `unique`, a stamp that is
        taken moves forward a second at a time, so two quick runs never collide;
        without it, a taken stamp raises FileExistsError."""
        while True:
            try:
                return RunWriter(self, season, started)
            except FileExistsError:
                if not unique:
                    raise
                started += timedelta(seconds=1)

    def runs(self) -> list[RawRun]:
        """Every complete run, oldest first."""
        found = []
        for manifest in self.root.glob(f"season=*/date=*/run=*/{MANIFEST}"):
            run_dir = manifest.parent
            match = _RUN_DIR.match(run_dir.relative_to(self.root).as_posix())
            if match:
                found.append(RawRun(match["season"], match["date"], match["stamp"], run_dir))
        return sorted(found, key=lambda run: run.stamp)

    def find(self, which: str = "latest") -> RawRun:
        """"latest", a date (YYYY-MM-DD: that day's last run) or a run stamp."""
        runs = self.runs()
        if not runs:
            raise FileNotFoundError(f"No raw runs in {self.root}. Run `poetry run fpl-pipeline` first.")
        if which == "latest":
            return runs[-1]
        matches = [run for run in runs if which in (run.date, run.stamp)]
        if not matches:
            raise FileNotFoundError(f"No raw run for {which!r} in {self.root}")
        return matches[-1]


# --- One-time import of the old layout ------------------------------------------

_LEGACY = re.compile(r"^(?P<stamp>\d{8}T\d{6}Z)_(?P<name>bootstrap_static|fixtures|player_history)\.json$")


def import_legacy_snapshots(store: RawStore, legacy_dir: Path = RAW_DIR) -> list[RawRun]:
    """Convert the old `<stamp>_<name>.json` files (the pipeline kept the last
    three) into runs, then move the old files to `legacy/`. The old player
    file kept only each player's `history`, so those runs have no
    `history_past` or `fixtures` in element_summary; the manifest says so."""
    files: dict[str, list[tuple[str, Path]]] = {}
    for path in sorted(legacy_dir.glob("*.json")):
        match = _LEGACY.match(path.name)
        if match:
            files.setdefault(match["name"], []).append((match["stamp"], path))
    imported = []
    for stamp, bootstrap_path in files.get("bootstrap_static", []):
        # The fixtures and player files of the same run are the first ones saved at or after it.
        fixtures = next((p for s, p in files.get("fixtures", []) if s >= stamp), None)
        history = next((p for s, p in files.get("player_history", []) if s >= stamp), None)
        if fixtures is None or history is None:
            continue
        bootstrap = json.loads(bootstrap_path.read_text())
        started = datetime.strptime(stamp, STAMP_FORMAT).replace(tzinfo=timezone.utc)
        try:
            writer = store.begin_run(season_of(bootstrap["events"]), started)
        except FileExistsError:
            continue  # imported before
        writer.put_json(BOOTSTRAP, bootstrap)
        writer.put_json(FIXTURES, json.loads(fixtures.read_text()))
        by_player = json.loads(history.read_text())
        writer.put_jsonl(ELEMENT_SUMMARY, ({"player_id": int(pid), "response": {"history": rows}}
                                           for pid, rows in by_player.items()))
        imported.append(writer.commit(source="legacy import", element_summary_has="history only"))
    moved = legacy_dir / "legacy"
    for group in files.values():
        for _, path in group:
            moved.mkdir(exist_ok=True)
            path.rename(moved / path.name)
    return imported
