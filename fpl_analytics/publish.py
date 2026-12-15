"""`poetry run fpl-publish`: put the database where the hosted app can read it.

The file is uploaded to a GitHub Release asset on a fixed tag, so its download
URL never changes. The hosted dashboard reads that URL from `FPL_DB_URL`.
Uses the `gh` CLI, which is signed in locally and in GitHub Actions.
"""

import argparse
import logging
import sys

from fpl_analytics import github
from fpl_analytics.logs import setup_logging
from fpl_analytics.paths import DB_PATH

log = logging.getLogger(__name__)

RELEASE_TAG = "data-latest"
RELEASE_TITLE = "Latest data"
RELEASE_NOTES = (
    "The newest FPL database, replaced by every scheduled refresh. "
    "This is published data, not a software release."
)


def publish(tag: str = RELEASE_TAG) -> str:
    """Upload the database, creating the release on first use. Returns the URL."""
    if not DB_PATH.exists():
        raise FileNotFoundError(f"{DB_PATH} does not exist. Run `poetry run fpl-pipeline` first.")
    if not github.release_exists(tag):
        log.info("Creating the %s release...", tag)
        github.gh("release", "create", tag, "--title", RELEASE_TITLE, "--notes", RELEASE_NOTES)
    log.info("Uploading %s (%.1f MB)...", DB_PATH.name, DB_PATH.stat().st_size / 1e6)
    github.gh("release", "upload", tag, str(DB_PATH), "--clobber")
    url = f"https://github.com/{github.repo_name()}/releases/download/{tag}/{DB_PATH.name}"
    log.info("Published. The hosted app reads it from %s", url)
    return url


def main() -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description="Publish the database for the hosted dashboard.")
    parser.add_argument("--tag", default=RELEASE_TAG, help="Release tag to upload to (default %(default)s).")
    try:
        publish(parser.parse_args().tag)
    except (github.GitHubError, FileNotFoundError) as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
