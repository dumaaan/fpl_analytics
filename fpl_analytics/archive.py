"""`fpl-raw`: keep the raw store in GitHub releases, so its history outlives
the machine that fetched it.

GitHub Actions starts every run on a new machine, so the local raw store
(storage.py) is gone after each run. The workflow therefore uploads each new
run as one asset to a release for its month: `raw-2026-12` holds every run
started in December 2026. One release per month keeps each release far below
GitHub's limit of 1,000 assets. An asset is never replaced: a run is
uploaded once and stays as it was.

  fpl-raw push             upload every local run that is not in a release yet
  fpl-raw pull [--month M] download runs into the local store (all, or one month)
  fpl-raw list             show the archived runs

An asset is an uncompressed tar of the run folder (its files are already
gzip), named `<season>_<stamp>.tar`.
"""

import argparse
import logging
import re
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

from fpl_analytics import github
from fpl_analytics.logs import setup_logging
from fpl_analytics.paths import RAW_DIR
from fpl_analytics.storage import MANIFEST, RawRun, RawStore

log = logging.getLogger(__name__)

TAG_PREFIX = "raw-"
_ASSET = re.compile(r"^(?P<season>\d{4}-\d{2})_(?P<stamp>(?P<y>\d{4})(?P<m>\d{2})\d{2}T\d{6}Z)\.tar$")


def asset_name(run: RawRun) -> str:
    return f"{run.season}_{run.stamp}.tar"


def release_tag(stamp: str) -> str:
    """raw-YYYY-MM for a run stamp YYYYMMDDTHHMMSSZ."""
    return f"{TAG_PREFIX}{stamp[:4]}-{stamp[4:6]}"


def pack(run: RawRun, folder: Path) -> Path:
    """Write the run as `<folder>/<season>_<stamp>.tar`, paths relative to the store root."""
    target = folder / asset_name(run)
    arcroot = f"season={run.season}/date={run.date}/run={run.stamp}"
    with tarfile.open(target, "w") as tar:
        for file in sorted(run.path.iterdir()):
            tar.add(file, arcname=f"{arcroot}/{file.name}")
    return target


def unpack(archive: Path, store: RawStore) -> RawRun:
    """Extract one downloaded asset into the store. Every member must sit in the
    run folder its name promises, and the run must have a manifest."""
    match = _ASSET.match(archive.name)
    if not match:
        raise ValueError(f"{archive.name} is not a raw run asset")
    stamp, season = match["stamp"], match["season"]
    date = f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"
    arcroot = f"season={season}/date={date}/run={stamp}"
    with tarfile.open(archive) as tar:
        members = tar.getmembers()
        for member in members:
            if not member.isfile() or Path(member.name).parent.as_posix() != arcroot or "/" in Path(member.name).name:
                raise ValueError(f"{archive.name} holds an unexpected entry: {member.name}")
        if f"{arcroot}/{MANIFEST}" not in {m.name for m in members}:
            raise ValueError(f"{archive.name} has no manifest")
        final = store.root / arcroot
        tmp = final.with_name(final.name + ".tmp")
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.mkdir(parents=True)
        for member in members:
            with tar.extractfile(member) as src, open(tmp / Path(member.name).name, "wb") as dst:
                shutil.copyfileobj(src, dst)
    tmp.rename(final)
    return RawRun(season, date, stamp, final)


def archived_runs() -> dict[str, str]:
    """{asset name: release tag} for every archived run."""
    found = {}
    for tag in github.release_tags(TAG_PREFIX):
        for name in github.asset_names(tag):
            if _ASSET.match(name):
                found[name] = tag
    return found


def push(store: RawStore) -> list[str]:
    """Upload every local run that no release holds yet. Returns the uploaded names."""
    done = archived_runs()
    uploaded = []
    with tempfile.TemporaryDirectory() as folder:
        for run in store.runs():
            name = asset_name(run)
            if name in done:
                continue
            tag = release_tag(run.stamp)
            github.ensure_release(tag, f"Raw FPL data {tag[len(TAG_PREFIX):]}",
                                  "Every FPL API response the pipeline fetched this month, one asset per run. "
                                  "Published data, not a software release. See fpl_analytics/archive.py.")
            github.gh("release", "upload", tag, str(pack(run, Path(folder))))  # no --clobber: never replace
            log.info("Uploaded raw run %s to release %s", name, tag)
            uploaded.append(name)
    if not uploaded:
        log.info("Every local raw run is already archived.")
    return uploaded


def pull(store: RawStore, month: str | None = None) -> list[RawRun]:
    """Download archived runs that the local store does not have."""
    have = {asset_name(run) for run in store.runs()}
    pulled = []
    with tempfile.TemporaryDirectory() as folder:
        for name, tag in sorted(archived_runs().items()):
            if name in have or (month and tag != f"{TAG_PREFIX}{month}"):
                continue
            github.gh("release", "download", tag, "--pattern", name, "--dir", folder)
            pulled.append(unpack(Path(folder) / name, store))
            log.info("Downloaded raw run %s", name)
    return pulled


def main() -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description="Keep the raw store in GitHub releases.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("push", help="Upload local runs that are not archived yet.")
    pull_cmd = commands.add_parser("pull", help="Download archived runs into the local store.")
    pull_cmd.add_argument("--month", help="Only this month, as YYYY-MM.")
    commands.add_parser("list", help="Show the archived runs.")
    args = parser.parse_args()
    store = RawStore(RAW_DIR)
    try:
        if args.command == "push":
            push(store)
        elif args.command == "pull":
            log.info("%d run(s) downloaded.", len(pull(store, args.month)))
        else:
            for name, tag in sorted(archived_runs().items()):
                print(f"{tag}  {name}")
    except github.GitHubError as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
