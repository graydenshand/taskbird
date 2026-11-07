import sys
import threading
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

import click

from taskbird import Pool
from taskbird._backend import BACKENDS, make_backend, make_env_store
from taskbird._backend.abc import Backend, BackendError, EnvStore, check_var_name
from taskbird._config import configured_app, find_project_root, load_app, resolve_name
from taskbird._images import ImageError
from taskbird._scheduler import Scheduler, describe_schedule, find_task
from taskbird._scheduler import enqueue as enqueue_run
from taskbird._worker import Worker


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

    @cached_property
    def env(self) -> EnvStore:
        try:
            return make_env_store(self.backend_name, self.root, self.name)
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
    envvar="TASKBIRD_APP",
    help="Module that defines your pools. Defaults to [tool.taskbird] app in pyproject.toml.",
)
@click.option(
    "--backend",
    envvar="TASKBIRD_BACKEND",
    type=click.Choice(BACKENDS),
    default="local",
    show_default=True,
)
@click.pass_context
def cli(ctx: click.Context, app: str | None, backend: str):
    """taskbird CLI"""
    root = find_project_root(Path.cwd())
    name = resolve_name(root, app)
    app = app or configured_app(root)
    if app is None:
        raise click.UsageError(
            "No app configured. Set `app` under [tool.taskbird] in pyproject.toml, or pass --app / TASKBIRD_APP."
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
    loops = [Worker(project.backend, pool, project.pools, env=project.env).loop for pool in pools]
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
    """List every task, as <pool>.<task>, and what triggers it."""
    rows = [
        (task.qualified_name, ", ".join(describe_schedule(task)) or "-")
        for pool in project.pools
        for task in pool.tasks
    ]
    if not rows:
        click.echo(f"App {project.app!r} defines no tasks.")
        return
    rows.insert(0, ("TASK", "TRIGGER"))
    width = max(len(row[0]) for row in rows)
    for name, trigger in rows:
        click.echo(f"{name:<{width}}  {trigger}")


@cli.command()
@click.argument("task_ref", metavar="POOL.TASK")
@click.pass_obj
def enqueue(project: Project, task_ref: str):
    """Add a run of a task to its pool's queue, outside its schedule.

    Name the task as <pool>.<task>, or just <task> if only one pool has it.
    """
    try:
        pool, task = find_task(project.pools, task_ref)
    except LookupError as e:
        raise click.UsageError(str(e)) from e
    try:
        run = enqueue_run(project.backend, pool, task.name)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"Queued {task.qualified_name} as {run.run_id}")


@cli.group()
def env():
    """Manage the environment variables tasks run with.

    Workers set them in os.environ before each run, so changes take effect on
    the next run. Variables are secret unless set with --plain: a secret's
    value is never shown.
    """


@env.command("list")
@click.pass_obj
def env_list(project: Project):
    """List variables, with values for those that aren't secret."""
    try:
        found = project.env.list()
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if not found:
        click.echo(f"No environment variables set for {project.backend_name}.")
        return
    rows = [("NAME", "UPDATED", "VALUE")]
    for var in found:
        updated = var.updated_at.astimezone().strftime("%Y-%m-%d %H:%M") if var.updated_at else "-"
        rows.append((var.name, updated, "(secret)" if var.secret else var.value))
    name_width = max(len(row[0]) for row in rows)
    updated_width = max(len(row[1]) for row in rows)
    for name, updated, value in rows:
        click.echo(f"{name:<{name_width}}  {updated:<{updated_width}}  {value}")


def _var_name(ctx, param, value: str) -> str:
    try:
        return check_var_name(value)
    except ValueError as e:
        raise click.BadParameter(str(e)) from e


@env.command("set")
@click.argument("name", callback=_var_name)
@click.argument("value", required=False)
@click.option("--plain", is_flag=True, help="Not a secret: its value can be shown, and given as an argument.")
@click.pass_obj
def env_set(project: Project, name: str, value: str | None, plain: bool):
    """Create or overwrite the variable NAME.

    Secret values are prompted for, or read from stdin, e.g.
    `taskbird env set SSH_KEY < id_ed25519`, never taken as arguments, which would
    leave them in your shell history. Plain values can be, e.g.
    `taskbird env set --plain LOG_LEVEL debug`.
    """
    if value is not None and not plain:
        raise click.UsageError("Secret values can't be given as arguments. Omit VALUE to be prompted, or use --plain.")
    if value is None:
        if sys.stdin.isatty():
            value = click.prompt(f"Value for {name}", hide_input=not plain, confirmation_prompt=not plain)
        else:
            # One trailing newline is from `echo` or the end of a file, not the value
            value = sys.stdin.read().removesuffix("\n")
    if not value:
        raise click.UsageError("Values can't be empty.")
    try:
        project.env.put(name, value, secret=not plain)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"Set {name} ({'plain' if plain else 'secret'}) for {project.backend_name}.")


@env.command("delete")
@click.argument("name", callback=_var_name)
@click.pass_obj
def env_delete(project: Project, name: str):
    """Delete the variable NAME."""
    try:
        deleted = project.env.delete(name)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if not deleted:
        raise click.ClickException(f"No variable named {name!r} for {project.backend_name}.")
    click.echo(f"Deleted {name} from {project.backend_name}.")


@cli.command()
@click.option("--port", default=8642, show_default=True)
@click.option("--no-browser", is_flag=True, help="Don't open the UI in a browser.")
@click.pass_obj
def ui(project: Project, port: int, no_browser: bool):
    """Serve a local web UI for browsing runs and triggering tasks."""
    from taskbird._ui import serve

    serve(project, port=port, open_browser=not no_browser)


def _require_cloud(project: Project, command: str):
    if project.backend_name == "local":
        raise click.UsageError(f"Choose a cloud backend, e.g. `taskbird --backend aws {command}`.")


@cli.command()
@click.pass_obj
def deploy(project: Project):
    """Build the project image and deploy it."""
    _require_cloud(project, "deploy")
    from taskbird._backend import aws

    try:
        aws.deploy(project.root, project.name, project.app, project.pools)
    except (ImageError, aws.DeployError) as e:
        raise click.ClickException(str(e)) from e


@cli.command()
@click.option("--yes", is_flag=True, help="Don't ask for confirmation.")
@click.pass_obj
def destroy(project: Project, yes: bool):
    """Delete the deployment, including its run history, images and environment variables."""
    _require_cloud(project, "destroy")
    from taskbird._backend import aws

    if not yes:
        click.confirm(
            "This deletes every resource in the deployment, including run history, images and environment variables."
            " Continue?",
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
    from taskbird._backend.aws import serve_lambda_scheduler

    serve_lambda_scheduler(project.backend, project.pools)
