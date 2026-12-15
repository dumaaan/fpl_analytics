"""The `gh` CLI, for publishing to GitHub releases. It is signed in locally
after `gh auth login`, and in GitHub Actions through GH_TOKEN."""

import json
import subprocess


class GitHubError(RuntimeError):
    pass


def gh(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    try:
        result = subprocess.run(["gh", *args], capture_output=True, text=True)
    except FileNotFoundError:
        raise GitHubError("The GitHub CLI (gh) is not installed. See https://cli.github.com.") from None
    if check and result.returncode != 0:
        raise GitHubError(f"gh {' '.join(args)} failed: {result.stderr.strip() or result.stdout.strip()}")
    return result


def release_exists(tag: str) -> bool:
    return gh("release", "view", tag, check=False).returncode == 0


def ensure_release(tag: str, title: str, notes: str) -> None:
    """Create the release on first use. It is never marked "latest", so
    `data-latest` keeps that place."""
    if not release_exists(tag):
        gh("release", "create", tag, "--title", title, "--notes", notes, "--latest=false")


def asset_names(tag: str) -> list[str]:
    out = gh("release", "view", tag, "--json", "assets").stdout
    return [asset["name"] for asset in json.loads(out)["assets"]]


def release_tags(prefix: str) -> list[str]:
    out = gh("release", "list", "--limit", "1000", "--json", "tagName").stdout
    return sorted(r["tagName"] for r in json.loads(out) if r["tagName"].startswith(prefix))


def repo_name() -> str:
    return gh("repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner").stdout.strip()
