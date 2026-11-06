import threading
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

import click

from ezup import Pool
from ezup._backend import BACKENDS, make_backend
from ezup._backend.abc import Backend, BackendError
from ezup._config import configured_app, find_project_root, load_app, resolve_name
from ezup._images import ImageError
from ezup._scheduler import Scheduler, describe_schedule, find_task_pool
from ezup._scheduler import enqueue as enqueue_run
from ezup._worker import Worker


@dataclass
class Project:
    root: Path
    app: str
    # The --app when one is passed, else the [project] name; names the deployment
    name: str | None
    pools: list[Pool]
    backend_name: str

    @cached_property
    def backend(self) -> Backend:
        # Created on first use: deploying doesn't need one, and the aws backend
        # needs the deployment to exist
        try:
            return make_backend(self.backend_name, self.root, self.name)
        except BackendError as e:
            raise click.ClickException(str(e)) from e

    def pool(self, name: str) -> Pool:
        for pool in self.pools:
            if pool.pool_name == name:
                return pool
        raise click.UsageError(f"No pool named {name!r}.")


@click.group()
@click.option(
    "--app",
    envvar="EZUP_APP",
    help="Module that defines your pools. Defaults to [tool.ezup] app in pyproject.toml.",
)
@click.option(
    "--backend",
    envvar="EZUP_BACKEND",
    type=click.Choice(BACKENDS),
    default="local",
    show_default=True,
)
@click.pass_context
def cli(ctx: click.Context, app: str | None, backend: str):
    """EZUP CLI"""
    root = find_project_root(Path.cwd())
    name = resolve_name(root, app)
    app = app or configured_app(root)
    if app is None:
        raise click.UsageError(
            "No app configured. Set `app` under [tool.ezup] in pyproject.toml, or pass --app / EZUP_APP."
        )
    root = root or Path.cwd()
    ctx.obj = Project(root=root, app=app, name=name, pools=load_app(app, root), backend_name=backend)


@cli.command()
@click.option("--pool", "pool_names", multiple=True, help="Only run workers for this pool. Repeatable.")
@click.option("--with-scheduler", is_flag=True, help="Also enqueue runs as they come due.")
@click.pass_obj
def start(project: Project, pool_names: tuple[str, ...], with_scheduler: bool):
    """Run a worker for every pool in this process, and optionally the scheduler."""
    if with_scheduler and project.backend_name != "local":
        # Deployments schedule on their own, and a second scheduler would queue runs twice
        raise click.UsageError("--with-scheduler only works with the local backend.")
    pools = [project.pool(name) for name in pool_names] if pool_names else project.pools
    loops = [Worker(project.backend, pool, project.pools).loop for pool in pools]
    if with_scheduler:
        loops.append(Scheduler(project.backend, project.pools).loop)
    if not loops:
        raise click.UsageError(f"App {project.app!r} defines no pools.")
    *background, main = loops
    for loop in background:
        threading.Thread(target=loop, daemon=True).start()
    main()


@cli.command()
@click.pass_obj
def tasks(project: Project):
    """List every task, its pool, and what triggers it."""
    rows = [
        (pool.pool_name, task.name, ", ".join(describe_schedule(task)) or "-")
        for pool in project.pools
        for task in pool.tasks
    ]
    if not rows:
        click.echo(f"App {project.app!r} defines no tasks.")
        return
    rows.insert(0, ("POOL", "TASK", "TRIGGER"))
    pool_width = max(len(row[0]) for row in rows)
    task_width = max(len(row[1]) for row in rows)
    for pool_name, task_name, trigger in rows:
        click.echo(f"{pool_name:<{pool_width}}  {task_name:<{task_width}}  {trigger}")


@cli.command()
@click.argument("task_name")
@click.option("--pool", "pool_name", help="The task's pool, if its name isn't unique.")
@click.pass_obj
def enqueue(project: Project, task_name: str, pool_name: str | None):
    """Add a run of a task to its pool's queue, outside its schedule."""
    if pool_name:
        project.pool(pool_name)  # a clear error for a pool that doesn't exist
    try:
        pool = find_task_pool(project.pools, task_name, pool_name)
    except LookupError as e:
        raise click.UsageError(str(e)) from e
    try:
        run = enqueue_run(project.backend, pool, task_name)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"Queued {pool.pool_name}/{task_name} as {run.run_id}")


@cli.command()
@click.option("--port", default=8642, show_default=True)
@click.option("--no-browser", is_flag=True, help="Don't open the UI in a browser.")
@click.pass_obj
def ui(project: Project, port: int, no_browser: bool):
    """Serve a local web UI for browsing runs and triggering tasks."""
    from ezup._ui import serve

    serve(project, port=port, open_browser=not no_browser)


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
        aws.deploy(project.root, project.name, project.app, project.pools)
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
            "This deletes every resource in the deployment, including run history and images. Continue?",
            abort=True,
        )
    try:
        aws.destroy(project.name)
    except aws.DeployError as e:
        raise click.ClickException(str(e)) from e


@cli.command("lambda-scheduler", hidden=True)
@click.pass_obj
def lambda_scheduler(project: Project):
    """Serve scheduler ticks as the deployment's AWS Lambda function."""
    from ezup._backend.aws import serve_lambda_scheduler

    serve_lambda_scheduler(project.backend, project.pools)
