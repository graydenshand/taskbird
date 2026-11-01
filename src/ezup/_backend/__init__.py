"""Choosing a backend by name, without importing cloud SDKs until one is chosen."""

import os
from pathlib import Path

from .abc import Backend, Deployment

BACKENDS = ("local", "aws")
CLOUD_BACKENDS = ("aws",)


def make_backend(name: str, root: Path, project: str | None) -> Backend:
    """The backend `name` for the project at `root` named `project`.

    BackendError if it isn't deployed.
    """
    if name == "aws":
        from .aws import AWSBackend

        # Deployed containers are told their stack; anywhere else, look it up
        if "EZUP_STACK" in os.environ:
            return AWSBackend.from_env()
        return AWSBackend.from_stack(project)
    if name == "local":
        from .local import LocalBackend

        return LocalBackend(root / ".ezup")
    raise ValueError(f"Unknown backend {name!r}.")


def deployment(name: str, project: str | None) -> Deployment | None:
    """The state of the project's deployment on a cloud backend; None for local."""
    if name == "aws":
        from .aws import deployment as aws_deployment

        return aws_deployment(project)
    return None
