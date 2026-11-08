"""Choosing a target's backend, without importing cloud SDKs until one is chosen."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from .abc import Backend, Deployment, EnvStore

if TYPE_CHECKING:
    from taskbird._config import Target

BACKENDS = ("local", "aws")


def make_backend(target: Target, root: Path, project: str | None) -> Backend:
    """The backend of `target` for the project at `root` named `project`.

    BackendError if it isn't deployed.
    """
    if target.backend == "aws":
        from .aws import AWSBackend

        return AWSBackend.for_target(project, target)
    if target.backend == "local":
        from .local import LocalBackend

        return LocalBackend(root / ".taskbird")
    raise ValueError(f"Unknown backend {target.backend!r}.")


def make_env_store(target: Target, root: Path, project: str | None) -> EnvStore:
    """The environment variables of `target` for the project at `root` named `project`.

    Unlike make_backend, this works before anything is deployed.
    """
    if target.backend == "aws":
        from .aws import env_store

        return env_store(project, target)
    if target.backend == "local":
        from .local import FileEnvStore

        return FileEnvStore(root / ".taskbird" / "env.json")
    raise ValueError(f"Unknown backend {target.backend!r}.")


def deployment(target: Target, project: str | None) -> Deployment | None:
    """The state of the project's deployment to a cloud target; None for local."""
    if target.backend == "aws":
        from .aws import deployment as aws_deployment

        return aws_deployment(project, target)
    return None
