import threading
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

import click

from ezup import Pool
from ezup._backend.abc import Backend
from ezup._config import configured_app, find_project_root, load_app
from ezup._images import ImageError
from ezup._scheduler import Scheduler
from ezup._worker import Worker


@dataclass
class Project:
    root: Path
    app: str
    pools: list[Pool]
    backend_name: str

    @cached_property
    def backend(self) -> Backend:
        # Created on first use: deploying doesn't need one, and the aws backend
        # only exists inside a deployment
        return make_backend(self.backend_name, self.root)

    def pool(self, name: str) -> Pool:
        for pool in self.pools:
            if pool.pool_name == name:
                return pool
        raise click.UsageError(f"No pool named {name!r}.")


def make_backend(name: str, root: Path) -> Backend:
    if name == "aws":
        from ezup._backend.aws import AWSBackend

        return AWSBackend.from_env()
    from ezup._backend.local import LocalBackend

    return LocalBackend(root / ".ezup")


@click.group()
@click.option(
    "--app",
    envvar="EZUP_APP",
    help="Module that defines your pools. Defaults to [tool.ezup] app in pyproject.toml.",
)
@click.option(
    "--backend",
    envvar="EZUP_BACKEND",
    type=click.Choice(["local", "aws"]),
    default="local",
    show_default=True,
)
@click.pass_context
def cli(ctx: click.Context, app: str | None, backend: str):
    """EZUP CLI"""
    root = find_project_root(Path.cwd())
    app = app or configured_app(root)
    if app is None:
        raise click.UsageError(
            "No app configured. Set `app` under [tool.ezup] in pyproject.toml, "
            "or pass --app / EZUP_APP."
        )
    root = root or Path.cwd()
    ctx.obj = Project(root=root, app=app, pools=load_app(app, root), backend_name=backend)


@cli.command()
@click.pass_obj
def run(project: Project):
    """Run the scheduler and a worker for every pool in this process."""
    for pool in project.pools:
        worker = Worker(project.backend, pool)
        threading.Thread(target=worker.loop, daemon=True).start()
    Scheduler(project.backend, project.pools).loop()


@cli.command()
@click.option("--once", is_flag=True, help="Run a single tick and exit.")
@click.pass_obj
def scheduler(project: Project, once: bool):
    """Enqueue task runs as they come due."""
    scheduler = Scheduler(project.backend, project.pools)
    if once:
        scheduler.tick()
    else:
        scheduler.loop()


@cli.command()
@click.option("--pool", "pool_name", default="default", show_default=True)
@click.pass_obj
def worker(project: Project, pool_name: str):
    """Execute task runs from one pool's queue."""
    Worker(project.backend, project.pool(pool_name)).loop()


def _require_cloud(project: Project, command: str):
    if project.backend_name == "local":
        raise click.UsageError(f"Choose a cloud backend, e.g. `ezup --backend aws {command}`.")


@cli.command()
@click.pass_obj
def deploy(project: Project):
    """Build the project image and deploy it."""
    _require_cloud(project, "deploy")
    from ezup._backend import aws

    try:
        aws.deploy(project.root, project.app, project.pools)
    except (ImageError, aws.DeployError) as e:
        raise click.ClickException(str(e)) from e


@cli.command()
@click.option("--yes", is_flag=True, help="Don't ask for confirmation.")
@click.pass_obj
def destroy(project: Project, yes: bool):
    """Delete the deployment, including its run history and images."""
    _require_cloud(project, "destroy")
    from ezup._backend import aws

    if not yes:
        click.confirm(
            "This deletes every resource in the deployment, including run history "
            "and images. Continue?",
            abort=True,
        )
    try:
        aws.destroy(project.root)
    except aws.DeployError as e:
        raise click.ClickException(str(e)) from e


@cli.command("lambda-scheduler", hidden=True)
@click.pass_obj
def lambda_scheduler(project: Project):
    """Serve scheduler ticks as the deployment's AWS Lambda function."""
    from ezup._backend.aws import serve_lambda_scheduler

    serve_lambda_scheduler(project.backend, project.pools)
