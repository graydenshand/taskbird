import os
import threading
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

import click

from ezup import Pool, TaskRun
from ezup._backend.abc import Backend, BackendError
from ezup._config import configured_app, find_project_root, load_app
from ezup._images import ImageError
from ezup._runs import utcnow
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
        # needs the deployment to exist
        try:
            return make_backend(self.backend_name, self.root)
        except BackendError as e:
            raise click.ClickException(str(e)) from e

    def pool(self, name: str) -> Pool:
        for pool in self.pools:
            if pool.pool_name == name:
                return pool
        raise click.UsageError(f"No pool named {name!r}.")


def make_backend(name: str, root: Path) -> Backend:
    if name == "aws":
        from ezup._backend.aws import AWSBackend

        # Deployed containers are told their stack; anywhere else, look it up
        if "EZUP_STACK" in os.environ:
            return AWSBackend.from_env()
        return AWSBackend.from_stack(root)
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
@click.option(
    "--pool", "pool_names", multiple=True, help="Only run workers for this pool. Repeatable."
)
@click.option("--with-scheduler", is_flag=True, help="Also enqueue runs as they come due.")
@click.pass_obj
def start(project: Project, pool_names: tuple[str, ...], with_scheduler: bool):
    """Run a worker for every pool in this process, and optionally the scheduler."""
    if with_scheduler and project.backend_name != "local":
        # Deployments schedule on their own, and a second scheduler would queue runs twice
        raise click.UsageError("--with-scheduler only works with the local backend.")
    pools = [project.pool(name) for name in pool_names] if pool_names else project.pools
    loops = [Worker(project.backend, pool).loop for pool in pools]
    if with_scheduler:
        loops.append(Scheduler(project.backend, project.pools).loop)
    if not loops:
        raise click.UsageError(f"App {project.app!r} defines no pools.")
    *background, main = loops
    for loop in background:
        threading.Thread(target=loop, daemon=True).start()
    main()


@cli.command()
@click.argument("task_name")
@click.option("--pool", "pool_name", help="The task's pool, if its name isn't unique.")
@click.pass_obj
def enqueue(project: Project, task_name: str, pool_name: str | None):
    """Add a run of a task to its pool's queue, outside its schedule."""
    pools = [project.pool(pool_name)] if pool_name else project.pools
    matches = [pool for pool in pools if any(task.name == task_name for task in pool.tasks)]
    if not matches:
        raise click.UsageError(f"No task named {task_name!r}.")
    if len(matches) > 1:
        names = ", ".join(pool.pool_name for pool in matches)
        raise click.UsageError(f"Task {task_name!r} is in several pools ({names}); pass --pool.")
    pool = matches[0]
    run = TaskRun.new(pool.pool_name, task_name, utcnow())
    try:
        queue = project.backend.queue(pool.pool_name)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    project.backend.run_store.put(run)
    queue.put(run)
    project.backend.wake(pool, 1)
    click.echo(f"Queued {pool.pool_name}/{task_name} as {run.run_id}")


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
