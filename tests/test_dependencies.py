"""requirements.txt (used by Streamlit Cloud and GitHub Actions) must pin the
same versions as poetry.lock (used locally), so every place runs the same code."""

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_PIN = re.compile(r"^(?P<name>[A-Za-z0-9_.\-]+)==(?P<version>[^\s;]+)")


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _locked() -> dict[str, str]:
    lock = tomllib.loads((ROOT / "poetry.lock").read_text())
    return {_norm(p["name"]): p["version"] for p in lock["package"]}


def _pins(file: str) -> dict[str, str]:
    pins = {}
    for line in (ROOT / file).read_text().splitlines():
        match = _PIN.match(line.strip())
        if match:
            pins[_norm(match["name"])] = match["version"]
    return pins


def test_requirements_pin_exactly_the_locked_versions():
    locked = _locked()
    for file in ["requirements.txt", "requirements-dev.txt"]:
        pins = _pins(file)
        assert pins, f"{file} pins nothing"
        wrong = {n: (v, locked.get(n)) for n, v in pins.items() if locked.get(n) != v}
        assert not wrong, f"{file} differs from poetry.lock (pinned, locked): {wrong}"


def test_every_runtime_dependency_is_pinned():
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    direct = {_norm(n) for n in pyproject["tool"]["poetry"]["dependencies"] if n != "python"}
    assert direct <= set(_pins("requirements.txt"))
