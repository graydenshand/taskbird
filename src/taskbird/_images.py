"""Building the project image with Docker and pushing it to a registry.

Images are built for the host's platform by default, so no emulation is
needed when the deployment target runs that architecture.

The image is a uv project install on python:<version>-slim. Projects that
need more (system packages, binaries) set `dockerfile` under [tool.taskbird].
"""

import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from taskbird._config import taskbird_config

UV_IMAGE = "ghcr.io/astral-sh/uv:0.13.5"

DOCKERFILE = """\
FROM {uv_image} AS uv

FROM python:{python_version}-slim
COPY --from=uv /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /app

# Dependencies get their own layer, rebuilt only when the lockfile changes
RUN --mount=type=cache,target=/root/.cache/uv \\
    --mount=type=bind,source=uv.lock,target=uv.lock \\
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \\
    uv sync --locked --no-install-project --no-dev

COPY . /app
RUN --mount=type=cache,target=/root/.cache/uv \\
    uv sync --locked --no-dev

ENV PATH="/app/.venv/bin:$PATH"
"""

DOCKERIGNORE = """\
.git
.venv
.taskbird
**/__pycache__
**/*.py[oc]
"""

LINUX_ARM64 = "linux/arm64"
LINUX_AMD64 = "linux/amd64"


class ImageError(Exception):
    """The image couldn't be built or pushed."""


@dataclass(frozen=True)
class Image:
    """A pushed image. `uri` pins the digest, so deployments can't drift from a tag."""

    uri: str
    platform: str


def host_platform() -> str:
    """The Docker platform matching this machine, e.g. linux/arm64."""
    machine = platform.machine().lower()
    if machine in ("arm64", "aarch64"):
        return LINUX_ARM64
    if machine in ("x86_64", "amd64"):
        return LINUX_AMD64
    raise ImageError(f"Unsupported architecture {machine!r}.")


def python_version(root: Path) -> str:
    """The project's Python version from .python-version, else the running interpreter's."""
    path = root / ".python-version"
    if path.is_file():
        version = path.read_text().strip().splitlines()[0]
        if re.fullmatch(r"\d+\.\d+(\.\d+)?", version):
            return version
    return f"{sys.version_info.major}.{sys.version_info.minor}"


def check_docker():
    if shutil.which("docker") is None:
        raise ImageError(
            "Docker is required to build images. Install Docker Desktop, OrbStack, "
            "Colima or another engine that provides the `docker` command."
        )
    result = subprocess.run(["docker", "info"], capture_output=True, check=False)
    if result.returncode != 0:
        raise ImageError("Docker is installed but not running. Start it and try again.")


def docker_login(registry: str, username: str, password: str):
    """Log Docker in to a registry."""
    result = subprocess.run(
        ["docker", "login", "--username", username, "--password-stdin", registry],
        input=password.encode(),
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise ImageError(f"Docker login to {registry} failed: {result.stderr.decode().strip()}")


def build(root: Path, tag: str, platform: str, push: bool) -> str:
    """Build the project image and return its digest.

    With `push`, the image is pushed to `tag`'s registry (which must already be
    logged in) and the digest is the pushed manifest's.
    """
    check_docker()
    dockerfile = taskbird_config(root).get("dockerfile")
    if dockerfile is None and not (root / "uv.lock").is_file():
        raise ImageError("No uv.lock found. Run `uv lock` first.")

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        if dockerfile is None:
            dockerfile_path = tmp / "Dockerfile"
            dockerfile_path.write_text(DOCKERFILE.format(uv_image=UV_IMAGE, python_version=python_version(root)))
            # BuildKit prefers <Dockerfile>.dockerignore over the context's .dockerignore,
            # so the project's own ignore rules are appended to ours
            ignore = DOCKERIGNORE
            if (root / ".dockerignore").is_file():
                ignore += (root / ".dockerignore").read_text()
            (tmp / "Dockerfile.dockerignore").write_text(ignore)
        else:
            dockerfile_path = root / dockerfile

        metadata = tmp / "metadata.json"
        command = [
            "docker", "buildx", "build",
            "--platform", platform,
            "--file", str(dockerfile_path),
            "--tag", tag,
            "--metadata-file", str(metadata),
            "--push" if push else "--load",
            str(root),
        ]  # fmt: skip
        # Attestations turn the image into a multi-platform index, which some
        # runtimes (e.g. AWS Lambda) reject
        env = os.environ | {"BUILDX_NO_DEFAULT_ATTESTATIONS": "1"}
        if subprocess.run(command, env=env, check=False).returncode != 0:
            raise ImageError("Image build failed.")
        digest = json.loads(metadata.read_text())["containerimage.digest"]
        if push:
            digest = _pushed_digest(tag) or digest
        return digest


def _pushed_digest(tag: str) -> str | None:
    """The manifest digest Docker recorded when pushing `tag`, if the image is local.

    The docker driver (and older buildx) reports the image config's digest as
    containerimage.digest, which the registry doesn't know the image by.
    Builders that don't keep a local copy report the manifest digest instead.
    """
    result = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{json .RepoDigests}}", tag],
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    repository = tag.rsplit(":", 1)[0]
    for repo_digest in json.loads(result.stdout):
        name, _, digest = repo_digest.partition("@")
        if name == repository:
            return digest
    return None


def build_and_push(root: Path, repository_uri: str, platform: str | None = None) -> Image:
    """Build the project image and push it to a repository Docker is logged in to."""
    platform = platform or host_platform()
    digest = build(root, f"{repository_uri}:latest", platform, push=True)
    return Image(uri=f"{repository_uri}@{digest}", platform=platform)
