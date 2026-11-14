import json
import os
import re
import shutil
import signal
import sys
import threading
import time
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import cached_property
from pathlib import Path

import click

from taskbird import Pool, Status, TaskRun
from taskbird._attachments import check_attachment_name
from taskbird._backend import make_backend, make_env_store
from taskbird._backend.abc import Backend, BackendError, EnvStore, check_var_name
from taskbird._config import (
    LOCAL_TARGET,
    Target,
    configured_app,
    find_project_root,
    load_app,
    resolve_name,
    resolve_target,
)
from taskbird._history import DEFAULT_SINCE, find_runs, wait_for
from taskbird._images import ImageError
from taskbird._inputs import InputError
from taskbird._runs import RUN_ID, TERMINAL, utcnow
from taskbird._scheduler import Scheduler, cancel_run, describe_schedule, find_task
from taskbird._scheduler import enqueue as enqueue_run
from taskbird._supervisor import Supervisor
from taskbird._watchdog import Watchdog
from taskbird._worker import Worker


@dataclass
class Project:
    root: Path
    app: str
    # The [project] name; names deployments
    name: str | None
    pools: list[Pool]
    target: Target = LOCAL_TARGET
    # Every target, for the UI to switch between
    targets: dict[str, Target] = field(default_factory=lambda: {LOCAL_TARGET.name: LOCAL_TARGET})

    @cached_property
    def backend(self) -> Backend:
        # Created on first use: deploying doesn't need one, and the aws backend
        # needs the deployment to exist
        try:
            return make_backend(self.target, self.root, self.name)
        except BackendError as e:
            raise click.ClickException(str(e)) from e

    @cached_property
    def env(self) -> EnvStore:
        try:
            return make_env_store(self.target, self.root, self.name)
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
    "--target",
    "target_name",
    envvar="TASKBIRD_TARGET",
    help="Where to act: `local`, or a target under [tool.taskbird.targets] in pyproject.toml."
    " Defaults to [tool.taskbird] default_target, else `local`.",
)
@click.pass_context
def cli(ctx: click.Context, app: str | None, target_name: str | None):
    """taskbird CLI"""
    try:
        root = find_project_root(Path.cwd())
    except ValueError as e:
        raise click.UsageError(str(e)) from e
    name = resolve_name(root)
    app = app or configured_app(root)
    if app is None:
        raise click.UsageError(
            "No app configured. Set `app` under [tool.taskbird] in pyproject.toml, or pass --app / TASKBIRD_APP."
        )
    try:
        target, targets = resolve_target(root, target_name)
    except ValueError as e:
        raise click.UsageError(str(e)) from e
    root = root or Path.cwd()
    ctx.obj = Project(root=root, app=app, name=name, pools=load_app(app, root), target=target, targets=targets)


@cli.command()
@click.option("--pool", "pool_names", multiple=True, help="Only run workers for this pool. Repeatable.")
@click.option("--with-scheduler", is_flag=True, help="Also enqueue runs as they come due.")
@click.pass_obj
def start(project: Project, pool_names: tuple[str, ...], with_scheduler: bool):
    """Run a worker for every pool, each in its own process, and optionally the scheduler.

    Workers that exit, e.g. to stop a run that timed out or was cancelled, are
    restarted. Locally, this also finds runs whose worker died and marks them failed.
    """
    if with_scheduler and project.target.cloud:
        # Deployments schedule on their own, and a second scheduler would queue runs twice
        raise click.UsageError("--with-scheduler only works with the local target.")
    pools = [project.pool(name) for name in pool_names] if pool_names else project.pools
    if not pools:
        raise click.UsageError(f"App {project.app!r} defines no pools.")
    if with_scheduler:
        threading.Thread(target=Scheduler(project.backend, project.pools).loop, daemon=True).start()
    # Deployments run their own watchdog, in the scheduler Lambda
    watchdog = None if project.target.cloud else Watchdog(project.backend, [pool.pool_name for pool in project.pools])
    # Workers find the project the same way this did, from the same directory
    os.environ["TASKBIRD_APP"] = project.app
    os.environ["TASKBIRD_TARGET"] = project.target.name

    def command(pool_name: str) -> list[str]:
        return [sys.executable, "-m", "taskbird", "worker", "--pool", pool_name]

    Supervisor(command, [pool.pool_name for pool in pools], watchdog).run()


def _exit_with_parent(parent: int):
    """Exit once `taskbird start` has, e.g. if it was killed, rather than run on unsupervised."""
    while os.getppid() == parent:
        time.sleep(1)
    os._exit(1)


@cli.command(hidden=True)
@click.option("--pool", "pool_name", required=True, help="The pool to run a worker for.")
@click.pass_obj
def worker(project: Project, pool_name: str):
    """Run one worker for a pool in this process: deployed workers, and each of `taskbird start`'s.

    It exits to stop a run that times out or is cancelled; whatever started it starts another.
    """
    if os.environ.get("TASKBIRD_SUPERVISED") == "1":
        # `taskbird start` stops its workers itself on Ctrl+C, so their runs are marked as stopped
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        threading.Thread(target=_exit_with_parent, args=(os.getppid(),), daemon=True).start()
    pool = project.pool(pool_name)
    Worker(project.backend, pool, project.pools, env=project.env, exit_on_stop=True).loop()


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


def _parse_inputs(pairs: tuple[str, ...], raw_json: str | None) -> dict:
    """--input KEY=VALUE pairs, as strings, merged with a --json object."""
    inputs = {}
    if raw_json is not None:
        try:
            inputs = json.loads(sys.stdin.read() if raw_json == "-" else raw_json)
        except json.JSONDecodeError as e:
            raise click.BadParameter(f"not valid JSON: {e}", param_hint="--json") from e
        if not isinstance(inputs, dict):
            raise click.BadParameter("must be a JSON object", param_hint="--json")
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise click.BadParameter(f"expected KEY=VALUE, got {pair!r}", param_hint="--input")
        if key in inputs:
            raise click.BadParameter(f"{key!r} is given more than once", param_hint="--input")
        inputs[key] = value
    return inputs


@cli.command()
@click.argument("task_ref", metavar="POOL.TASK")
@click.option(
    "-i",
    "--input",
    "pairs",
    multiple=True,
    metavar="KEY=VALUE",
    help="An input for the task, passed as a string keyword argument. Repeatable.",
)
@click.option(
    "--json",
    "raw_json",
    metavar="OBJECT",
    help="Inputs as a JSON object, for values that aren't strings. '-' reads it from stdin.",
)
@click.option(
    "--wait",
    is_flag=True,
    help="Wait for the run to finish, through any retries, and exit non-zero unless it succeeds.",
)
@click.option(
    "--timeout",
    callback=lambda ctx, param, value: _parse_duration(value, param, bare_seconds=True),
    metavar="DURATION",
    help="With --wait, how long to wait, e.g. 600 (seconds) or 30m; exits non-zero after it. No limit by default.",
)
@click.pass_obj
def enqueue(
    project: Project,
    task_ref: str,
    pairs: tuple[str, ...],
    raw_json: str | None,
    wait: bool,
    timeout: timedelta | None,
):
    """Add a run of a task to its pool's queue, outside its schedule.

    Name the task as <pool>.<task>, or just <task> if only one pool has it.
    Inputs are passed to the task function as keyword arguments, e.g.
    `taskbird enqueue ingest -i path=data/2026-11.csv`.

    With --wait, e.g. in CI, it waits for the run, and for its retries if it
    fails and has retries left, then exits 0 if it succeeded and 1 otherwise.
    """
    if timeout is not None and not wait:
        raise click.UsageError("--timeout only applies with --wait.")
    try:
        pool, task = find_task(project.pools, task_ref)
    except LookupError as e:
        raise click.UsageError(str(e)) from e
    inputs = _parse_inputs(pairs, raw_json)
    try:
        run = enqueue_run(project.backend, pool, task.name, inputs=inputs)
    except InputError as e:
        raise click.UsageError(str(e)) from e
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"Queued {task.qualified_name} as {run.run_id}")
    if wait:
        _wait(project, run, timeout)


def _wait(project: Project, run: TaskRun, timeout: timedelta | None):
    """Wait for `run` and its retries to finish; exit non-zero unless it succeeded."""

    def on_retry(failed: TaskRun):
        click.echo(f"Attempt {failed.attempt} failed; retrying as {failed.retried_by}", err=True)

    seconds = None if timeout is None else timeout.total_seconds()
    try:
        final = wait_for(project.backend.run_store, run.run_id, seconds, on_retry=on_retry)
    except TimeoutError as e:
        raise click.ClickException(f"Stopped waiting: {e}") from e
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"{final.pool}.{final.task} {final.run_id} {final.status.value}")
    if final.status is not Status.SUCCEEDED:
        if final.error:
            click.echo(final.error.rstrip(), err=True)
        click.echo(f"Output: taskbird --target {project.target.name} logs {final.run_id}", err=True)
        sys.exit(1)


def _run_id(ctx, param, value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip().lower()
    if not RUN_ID.fullmatch(value):
        raise click.BadParameter(f"{value!r} isn't a run id, e.g. 019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d.")
    return value


def _get_run(project: Project, run_id: str) -> TaskRun:
    """The run with this id on the project's target; an error naming the target if there isn't one."""
    try:
        run = project.backend.run_store.get(run_id)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if run is None:
        # Ids are unique across targets, so the likeliest mistake is the wrong one
        raise click.ClickException(f"No run {run_id} on {project.target.name}. Use --target to look elsewhere.")
    return run


def _when(t: datetime | None, zone: bool = True) -> str:
    if t is None:
        return "-"
    return t.astimezone().strftime("%Y-%m-%d %H:%M:%S %Z" if zone else "%Y-%m-%d %H:%M:%S")


@cli.command()
@click.argument("run_id", callback=_run_id)
@click.pass_obj
def cancel(project: Project, run_id: str):
    """Cancel a queued or running run.

    A queued run won't start. A running run's task is stopped within a few
    seconds locally, or within about 20 seconds when deployed, by restarting its worker.
    Cancelled runs aren't retried and don't call failure handlers.
    """
    _get_run(project, run_id)
    try:
        run, cancelled = cancel_run(project.backend, run_id)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if not cancelled:
        raise click.ClickException(f"{run.pool}.{run.task} {run_id} has already finished ({run.status.value}).")
    click.echo(f"Cancelled {run.pool}.{run.task} {run_id}.")


DURATION = re.compile(r"(?P<n>\d+(?:\.\d+)?)(?P<unit>[smhdw])")
UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days", "w": "weeks"}


def _parse_duration(value: str | None, param=None, bare_seconds: bool = False) -> timedelta | None:
    """A duration such as 90s, 30m, 12h, 7d or 2w, or a number of seconds if `bare_seconds`."""
    if value is None:
        return None
    value = value.strip()
    if bare_seconds and re.fullmatch(r"\d+(?:\.\d+)?", value):
        return timedelta(seconds=float(value))
    match = DURATION.fullmatch(value)
    if not match:
        raise click.BadParameter(f"expected a duration such as 30m, 12h or 7d, got {value!r}", param=param)
    return timedelta(**{UNITS[match["unit"]]: float(match["n"])})


def _parse_since(ctx, param, value: str | None) -> datetime:
    """--since: a duration before now, or a date or time (local, unless it gives an offset)."""
    return utcnow() - DEFAULT_SINCE if value is None else _parse_time(value, param)


def _parse_until(ctx, param, value: str | None) -> datetime | None:
    """--until: like --since; none for up to now."""
    return None if value is None else _parse_time(value, param)


def _parse_time(value: str, param) -> datetime:
    """A duration before now, or a date or time (local, unless it gives an offset)."""
    if DURATION.fullmatch(value.strip()):
        return utcnow() - _parse_duration(value, param)
    try:
        when = datetime.fromisoformat(value)
    except ValueError:
        raise click.BadParameter(
            f"expected a duration such as 12h or 7d, or a date or time such as 2026-11-01, got {value!r}", param=param
        ) from None
    return when if when.tzinfo is not None else when.astimezone()


def _task_filter(project: Project, ref: str | None) -> tuple[str | None, str | None]:
    """--task: the pool and task it names. <pool>.<task> isn't looked up, so removed tasks' runs can be found."""
    if ref is None:
        return None, None
    pool_name, _, task_name = ref.rpartition(".")
    if pool_name:
        return pool_name, task_name
    try:
        pool, task = find_task(project.pools, ref)
    except LookupError as e:
        raise click.BadParameter(str(e), param_hint="--task") from e
    return pool.pool_name, task.name


def _run_json(run: TaskRun) -> dict:
    return json.loads(run.to_json())


def _duration(run: TaskRun) -> str:
    if run.started_at is None:
        return "-"
    return str((run.finished_at or utcnow()) - run.started_at).split(".")[0]


@cli.group(invoke_without_command=True)
@click.option("--task", "task_ref", metavar="POOL.TASK", help="Only runs of this task.")
@click.option(
    "--status",
    "statuses",
    multiple=True,
    type=click.Choice([s.value for s in Status]),
    help="Only runs with this status. Repeatable.",
)
@click.option(
    "--since",
    callback=_parse_since,
    metavar="WHEN",
    help="Only runs queued since then: a duration before now, e.g. 12h or 7d, or a date or time. 1d by default.",
)
@click.option(
    "--until",
    callback=_parse_until,
    metavar="WHEN",
    help="Only runs queued before then, like --since. Up to now by default.",
)
@click.option("--limit", default=20, show_default=True, type=click.IntRange(min=1), help="At most this many runs.")
@click.option("--json", "as_json", is_flag=True, help="Print the runs as a JSON array, for scripts.")
@click.pass_context
def runs(
    ctx: click.Context,
    task_ref: str | None,
    statuses: tuple[str, ...],
    since: datetime,
    until: datetime | None,
    limit: int,
    as_json: bool,
):
    """List recent runs, newest first, or look one up with `runs show`."""
    if ctx.invoked_subcommand is not None:
        return
    project: Project = ctx.obj
    pool_name, task_name = _task_filter(project, task_ref)
    try:
        found = find_runs(
            project.backend.run_store,
            since,
            until=until,
            pool=pool_name,
            task=task_name,
            statuses={Status(s) for s in statuses},
            limit=limit,
        )
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if as_json:
        click.echo(json.dumps([_run_json(run) for run in found], indent=2))
        return
    if not found:
        until_text = f" until {_when(until)}" if until else ""
        click.echo(f"No runs on {project.target.name} since {_when(since)}{until_text}.", err=True)
        return
    rows = [("RUN", "TASK", "STATUS", "QUEUED", "DURATION")]
    for run in found:
        status = run.status.value + (" (retried)" if run.retried_by else "")
        rows.append((run.run_id, f"{run.pool}.{run.task}", status, _when(run.queued_at, zone=False), _duration(run)))
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]) - 1)]
    for row in rows:
        click.echo("  ".join([*(cell.ljust(width) for cell, width in zip(row, widths, strict=False)), row[-1]]))


@runs.command("show")
@click.argument("run_id", callback=_run_id)
@click.option("--json", "as_json", is_flag=True, help="Print the run as JSON, with its attachments, for scripts.")
@click.pass_obj
def runs_show(project: Project, run_id: str, as_json: bool):
    """Show a run by its id: status, times, inputs, attachments and error."""
    run = _get_run(project, run_id)
    try:
        attachments = project.backend.run_store.list_attachments(run_id)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if as_json:
        data = _run_json(run)
        data["attachments"] = [_attachment_json(a) for a in attachments]
        click.echo(json.dumps(data, indent=2))
        return
    rows = [
        ("Run", run.run_id),
        ("Task", f"{run.pool}.{run.task}"),
        ("Status", run.status.value),
        ("Scheduled for", _when(run.scheduled_for)),
        ("Queued", _when(run.queued_at)),
        ("Started", _when(run.started_at)),
        ("Finished", _when(run.finished_at)),
    ]
    if run.started_at is not None and run.finished_at is not None:
        rows.append(("Duration", str(run.finished_at - run.started_at).split(".")[0]))
    if run.triggered_by is not None:
        rows.append(("Triggered by", run.triggered_by))
    if run.retry_of is not None:
        rows.append(("Attempt", f"{run.attempt}, retrying {run.retry_of}"))
        rows.append(("First attempt", run.first_attempt))
    if run.retried_by is not None:
        rows.append(("Retried as", run.retried_by))
    if run.inputs:
        rows.append(("Inputs", json.dumps(run.inputs)))
    if run.cost is not None:
        rows.append(("Cost", f"${run.cost:.4f}"))
    for i, attachment in enumerate(attachments):
        rows.append(("Attachments" if i == 0 else "", f"{attachment.name} ({attachment.size} bytes)"))
    width = max(len(label) for label, _ in rows)
    for label, value in rows:
        click.echo(f"{label:<{width}}  {value}")
    if run.error:
        click.echo(f"\n{run.error.rstrip()}")
    click.echo(f"\nOutput: taskbird --target {project.target.name} logs {run.run_id}")


# How often `logs --follow` checks for more output, in seconds; workers save it every 5
FOLLOW_INTERVAL = 2.0
DROPPED = re.compile(r"\[taskbird: (\d+) earlier characters dropped\]\n")


def _split_log(text: str) -> tuple[int, str]:
    """A saved log as how many characters were dropped from its start, and what's left."""
    match = DROPPED.match(text)
    return (int(match[1]), text[match.end() :]) if match else (0, text)


@cli.command()
@click.argument("run_id", callback=_run_id)
@click.option("-f", "--follow", is_flag=True, help="Keep printing output as it's saved, until the run finishes.")
@click.pass_obj
def logs(project: Project, run_id: str, follow: bool):
    """Print a run's output, as saved so far.

    Workers save a running task's output every few seconds, so --follow lags it by up to about 5 seconds.
    """
    run = _get_run(project, run_id)
    store = project.backend.run_store
    if follow:
        try:
            _follow(store, run)
        except BackendError as e:
            raise click.ClickException(str(e)) from e
        return
    try:
        text = store.get_log(run_id)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if text is None:
        click.echo(f"No output saved for {run.pool}.{run.task} ({run.status.value}).", err=True)
        return
    click.echo(text, nl=not text.endswith("\n"))


def _follow(store, run: TaskRun):
    """Print a run's output as it's saved, until it finishes."""
    printed = 0  # characters of output printed, counting any later dropped from the saved log
    queued_note = False
    while True:
        # The record first: if it's finished, the log read after it is complete
        run = store.get(run.run_id) or run
        dropped, text = _split_log(store.get_log(run.run_id) or "")
        if printed < dropped:
            click.echo(f"[taskbird: {dropped - printed} characters dropped]")
            printed = dropped
        new = text[printed - dropped :]
        if new:
            click.echo(new, nl=False)
            printed += len(new)
        if run.status in TERMINAL:
            if printed and not text.endswith("\n"):
                click.echo()
            click.echo(f"taskbird: {run.pool}.{run.task} {run.run_id} {run.status.value}", err=True)
            return
        if run.status is Status.QUEUED and not queued_note:
            click.echo(f"taskbird: {run.pool}.{run.task} is queued; waiting for it to start", err=True)
            queued_note = True
        time.sleep(FOLLOW_INTERVAL)


def _attachment_json(attachment) -> dict:
    return {
        "name": attachment.name,
        "size": attachment.size,
        "updated_at": attachment.updated_at.isoformat() if attachment.updated_at else None,
    }


@cli.group()
def attachments():
    """List and download the files tasks attached to their runs."""


@attachments.command("list")
@click.argument("run_id", callback=_run_id)
@click.pass_obj
def attachments_list(project: Project, run_id: str):
    """List a run's attachments, with their sizes."""
    run = _get_run(project, run_id)
    try:
        found = project.backend.run_store.list_attachments(run_id)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    if not found:
        click.echo(f"No attachments for {run.pool}.{run.task} {run_id}.", err=True)
        return
    rows = [("NAME", "SIZE", "UPDATED")]
    rows += [(a.name, str(a.size), _when(a.updated_at, zone=False)) for a in found]
    name_width = max(len(row[0]) for row in rows)
    size_width = max(len(row[1]) for row in rows)
    for name, size, updated in rows:
        click.echo(f"{name:<{name_width}}  {size:>{size_width}}  {updated}")


@attachments.command("get")
@click.argument("run_id", callback=_run_id)
@click.argument("name")
@click.option(
    "-o",
    "--output",
    type=click.Path(dir_okay=False, writable=True, allow_dash=True),
    help="Where to save it, or '-' for stdout. Defaults to NAME, in the current directory.",
)
@click.pass_obj
def attachments_get(project: Project, run_id: str, name: str, output: str | None):
    """Download the file NAME attached to a run."""
    try:
        check_attachment_name(name)
    except ValueError as e:
        raise click.BadParameter(str(e), param_hint="NAME") from e
    run = _get_run(project, run_id)
    store = project.backend.run_store
    try:
        data = store.open_attachment(run_id, name)
        if data is None:
            names = ", ".join(a.name for a in store.list_attachments(run_id)) or "none"
            raise click.ClickException(f"{run.pool}.{run.task} {run_id} has no attachment {name!r}. It has: {names}.")
        with closing(data):
            if output == "-":
                shutil.copyfileobj(data, sys.stdout.buffer)
                sys.stdout.buffer.flush()
                return
            path = Path(output or name)
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("wb") as f:
                shutil.copyfileobj(data, f)
    except BackendError as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"Saved {name} ({path.stat().st_size} bytes) to {path}", err=True)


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
        click.echo(f"No environment variables set for {project.target.name}.")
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
    click.echo(f"Set {name} ({'plain' if plain else 'secret'}) for {project.target.name}.")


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
        raise click.ClickException(f"No variable named {name!r} for {project.target.name}.")
    click.echo(f"Deleted {name} from {project.target.name}.")


@cli.command()
@click.option("--port", default=8642, show_default=True)
@click.option("--no-browser", is_flag=True, help="Don't open the UI in a browser.")
@click.option("--run", "run_id", callback=_run_id, help="Open the UI on this run, found by its id.")
@click.pass_obj
def ui(project: Project, port: int, no_browser: bool, run_id: str | None):
    """Serve a local web UI for browsing runs and triggering tasks."""
    from taskbird._ui import serve

    serve(project, port=port, open_browser=not no_browser, run_id=run_id)


def _require_cloud(project: Project, command: str):
    if not project.target.cloud:
        cloud = [name for name, target in project.targets.items() if target.cloud]
        if cloud:
            hint = f"e.g. `taskbird --target {cloud[0]} {command}`"
        else:
            hint = 'configure one in pyproject.toml, e.g. [tool.taskbird.targets.prod] with backend = "aws"'
        raise click.UsageError(f"`{command}` needs a cloud target: {hint}.")


@cli.command()
@click.pass_obj
def deploy(project: Project):
    """Build the project image and deploy it."""
    _require_cloud(project, "deploy")
    from taskbird._backend import aws

    try:
        aws.deploy(project.root, project.name, project.target, project.app, project.pools)
    except (ImageError, aws.DeployError) as e:
        raise click.ClickException(str(e)) from e


@cli.command()
@click.option("--yes", is_flag=True, help="Don't ask for confirmation.")
@click.pass_obj
def destroy(project: Project, yes: bool):
    """Delete the deployment, including its run history, images and environment variables."""
    _require_cloud(project, "destroy")
    from taskbird._backend import aws

    try:
        if not yes:
            where = aws.describe_destination(project.name, project.target)
            click.confirm(
                f"This deletes every resource in {where}, including run history, images and environment variables."
                " Continue?",
                abort=True,
            )
        aws.destroy(project.name, project.target)
    except aws.DeployError as e:
        raise click.ClickException(str(e)) from e


@cli.command("lambda-scheduler", hidden=True)
@click.pass_obj
def lambda_scheduler(project: Project):
    """Serve scheduler ticks as the deployment's AWS Lambda function."""
    from taskbird._backend.aws import serve_lambda_scheduler

    serve_lambda_scheduler(project.backend, project.pools)
