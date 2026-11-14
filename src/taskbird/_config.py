"""Locating and importing the user's project."""

import re
import sys
import tomllib
from dataclasses import dataclass, field
from importlib import import_module
from pathlib import Path

from taskbird import POOLS, Pool
from taskbird._backend import BACKENDS

LOCAL = "local"
# Target names become part of deployment names, e.g. taskbird-<project>-<target>
TARGET_NAME = re.compile(r"[a-z][a-z0-9-]*")


def find_project_root(start: Path) -> Path | None:
    """The nearest directory at or above `start` whose pyproject.toml has a [tool.taskbird] table.

    Other pyproject.toml files are passed over, so a script in a subdirectory of an
    unrelated project doesn't take on that project's name. ValueError if one can't be parsed.
    """
    for directory in (start, *start.parents):
        if (directory / "pyproject.toml").is_file() and "taskbird" in _pyproject(directory).get("tool", {}):
            return directory
    return None


def _pyproject(root: Path) -> dict:
    path = root / "pyproject.toml"
    with open(path, "rb") as f:
        try:
            return tomllib.load(f)
        except tomllib.TOMLDecodeError as e:
            raise ValueError(f"Can't parse {path}: {e}") from e


def taskbird_config(root: Path) -> dict:
    """The [tool.taskbird] table in pyproject.toml."""
    return _pyproject(root).get("tool", {}).get("taskbird", {})


def project_name(root: Path) -> str:
    """The [project] name in pyproject.toml."""
    name = _pyproject(root).get("project", {}).get("name")
    if name is None:
        raise ValueError(f"No [project] name in {root / 'pyproject.toml'}.")
    return name


def resolve_name(root: Path | None) -> str | None:
    """The [project] name, if there is one."""
    if root is None:
        return None
    try:
        return project_name(root)
    except (OSError, ValueError):
        return None


@dataclass(frozen=True)
class Target:
    """Somewhere the project runs: the built-in local one, or a deployment configured in pyproject.toml."""

    name: str
    backend: str
    # The backend's own settings: [tool.taskbird.<backend>], overridden key by key by the target's table
    settings: dict = field(default_factory=dict)

    @property
    def cloud(self) -> bool:
        return self.backend != LOCAL


LOCAL_TARGET = Target(LOCAL, LOCAL)


def load_targets(root: Path | None) -> dict[str, Target]:
    """Every target: the built-in `local`, then those under [tool.taskbird.targets].

    ValueError if the configuration is invalid.
    """
    try:
        config = taskbird_config(root) if root is not None else {}
    except FileNotFoundError:
        config = {}
    tables = config.get("targets", {})
    if not isinstance(tables, dict) or not all(isinstance(table, dict) for table in tables.values()):
        raise ValueError("[tool.taskbird.targets] must hold one table per target, e.g. [tool.taskbird.targets.prod].")
    targets = {LOCAL: LOCAL_TARGET}
    for name, table in tables.items():
        where = f"[tool.taskbird.targets.{name}]"
        if name == LOCAL:
            raise ValueError(f"{where}: `local` is built in and can't be configured.")
        if not TARGET_NAME.fullmatch(name):
            raise ValueError(f"{where}: target names may only contain lowercase letters, digits and '-'.")
        backend = table.get("backend")
        if backend == LOCAL:
            raise ValueError(f"{where}: only the built-in `local` target uses the local backend.")
        if backend not in BACKENDS:
            choices = ", ".join(repr(b) for b in BACKENDS if b != LOCAL)
            raise ValueError(f"{where} needs a `backend`: one of {choices}.")
        shared = config.get(backend, {})
        settings = {**shared, **{key: value for key, value in table.items() if key != "backend"}}
        targets[name] = Target(name, backend, settings)
    return targets


def resolve_target(root: Path | None, name: str | None) -> tuple[Target, dict[str, Target]]:
    """The target `name`, else [tool.taskbird] default_target, else `local`; and every target.

    ValueError if it doesn't exist or the configuration is invalid.
    """
    targets = load_targets(root)
    if name is None:
        try:
            config = taskbird_config(root) if root is not None else {}
        except FileNotFoundError:
            config = {}
        name = config.get("default_target", LOCAL)
        if name not in targets:
            raise ValueError(f"default_target {name!r} isn't a target. Targets: {', '.join(targets)}.")
    if name not in targets:
        raise ValueError(
            f"No target named {name!r}. Targets: {', '.join(targets)}."
            " Configure others under [tool.taskbird.targets.<name>] in pyproject.toml."
        )
    return targets[name], targets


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
