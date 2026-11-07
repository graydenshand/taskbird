"""Locating and importing the user's project."""

import sys
import tomllib
from importlib import import_module
from pathlib import Path

from taskbird import POOLS, Pool


def find_project_root(start: Path) -> Path | None:
    """The nearest directory at or above `start` containing a pyproject.toml."""
    for directory in (start, *start.parents):
        if (directory / "pyproject.toml").is_file():
            return directory
    return None


def _pyproject(root: Path) -> dict:
    with open(root / "pyproject.toml", "rb") as f:
        return tomllib.load(f)


def taskbird_config(root: Path) -> dict:
    """The [tool.taskbird] table in pyproject.toml."""
    return _pyproject(root).get("tool", {}).get("taskbird", {})


def project_name(root: Path) -> str:
    """The [project] name in pyproject.toml."""
    name = _pyproject(root).get("project", {}).get("name")
    if name is None:
        raise ValueError(f"No [project] name in {root / 'pyproject.toml'}.")
    return name


def resolve_name(root: Path | None, app: str | None) -> str | None:
    """The project's name: an app passed explicitly, else the [project] name."""
    if app is not None:
        return app
    if root is None:
        return None
    try:
        return project_name(root)
    except OSError, ValueError:
        return None


def configured_app(root: Path | None) -> str | None:
    """The `app` module named under [tool.taskbird] in pyproject.toml."""
    if root is None:
        return None
    return taskbird_config(root).get("app")


def load_app(app: str, root: Path) -> list[Pool]:
    """Import the app module, which registers its pools as a side effect."""
    # Projects that aren't installed (e.g. a bare script) import from their root
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    import_module(app)
    return POOLS
