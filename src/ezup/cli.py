import threading
from dataclasses import dataclass
from pathlib import Path

import click

from ezup import Pool
from ezup._backend.abc import Backend
from ezup._config import configured_app, find_project_root, load_app
from ezup._scheduler import Scheduler
from ezup._worker import Worker


@dataclass
class Project:
    pools: list[Pool]
    backend: Backend

    def pool(self, name: str) -> Pool:
        for pool in self.pools:
            if pool.pool_name == name:
                return pool
        raise click.UsageError(f"No pool named {name!r}.")


def make_backend(name: str, root: Path) -> Backend:
    if name == "aws":
        from ezup._backend.aws import AWSBackend

        return AWSBackend()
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
    ctx.obj = Project(pools=load_app(app, root), backend=make_backend(backend, root))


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
