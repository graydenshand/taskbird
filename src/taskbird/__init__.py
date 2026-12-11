"""Run Python tasks in the cloud, on a schedule or on demand.

```python
import os
from datetime import timedelta

import requests
import taskbird


def alert_slack(run: taskbird.TaskRun):
    # Called on a worker with the project's environment variables, after a run fails
    requests.post(os.environ["SLACK_WEBHOOK_URL"], json={"text": f"{run.pool}.{run.task} failed"})


pool = taskbird.Pool('default', failure_handler=alert_slack)

@pool.task(schedule=timedelta(minutes=5))
def check_the_weather():
    if raining():
        print("Still raining")


@pool.task(schedule="0 * * * *")
def sync_crm():
    # Set with `taskbird env set CRM_API_KEY`
    client = Client(api_key=os.environ["CRM_API_KEY"])


@pool.task(schedule="0 9 * * MON-FRI", tz="America/New_York")
def daily_report():
    build_report("report.pdf")
    # Kept with the run, to download from `taskbird ui`
    taskbird.attach("report.pdf")
    # Queue another task, in this pool or any other
    taskbird.enqueue(email_report)
```
"""

import inspect
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import timedelta

from ._attachments import attach, read_attachment
from ._enqueue import enqueue
from ._history import get_log, get_run, runs, wait
from ._inputs import InputError
from ._runs import Status, TaskRun
from ._schedule import Schedule, make_schedule

__all__ = [
    "POOLS",
    "FailureHandler",
    "InputError",
    "Pool",
    "Status",
    "Task",
    "TaskRun",
    "attach",
    "enqueue",
    "get_log",
    "get_run",
    "read_attachment",
    "runs",
    "wait",
]

FailureHandler = Callable[[TaskRun], object]
"""Called with a run after it fails. See `Pool`."""


def _check_failure_handler(handler):
    if handler is not None and not callable(handler):
        raise ValueError(f"failure_handler must be a function taking the failed TaskRun, got {handler!r}.")
    return handler


DEFAULT_TIMEOUT = timedelta(hours=12)
"""How long a run can take unless its pool or task says otherwise, so nothing runs forever by accident."""


def _check_timeout(timeout):
    if timeout is not None and (not isinstance(timeout, timedelta) or timeout <= timedelta(0)):
        raise ValueError(f"timeout must be a positive timedelta, or None for no limit, got {timeout!r}.")
    return timeout


CAPACITY_POLICIES = ("skip", "queue")
"""What a scheduled run does when it comes due while its task is at `max_active`. See `Pool.task()`."""


def _check_on_max_active(policy):
    if policy not in CAPACITY_POLICIES:
        raise ValueError(f"on_max_active must be one of {', '.join(map(repr, CAPACITY_POLICIES))}, got {policy!r}.")
    return policy


def _check_max_active(max_active):
    if max_active is not None and (isinstance(max_active, bool) or not isinstance(max_active, int) or max_active < 1):
        raise ValueError(f"max_active must be a whole number, 1 or more, or None for no limit, got {max_active!r}.")
    return max_active


MAX_RETRY_DELAY = timedelta(minutes=15)
"""The longest wait before a retry: SQS delays a message by at most 15 minutes."""


@dataclass(frozen=True)
class Retries:
    """How a task's failed runs are retried.

    - retries: how many more times to try after a run fails
    - delay: the wait before the first retry
    - backoff: what each later wait is multiplied by, e.g. 2.0 doubles it.
      Waits stop growing at 15 minutes.
    """

    retries: int = 0
    delay: timedelta = timedelta(minutes=1)
    backoff: float = 1.0

    def __post_init__(self):
        if isinstance(self.retries, bool) or not isinstance(self.retries, int) or self.retries < 0:
            raise ValueError(f"retries must be a whole number, 0 or more, got {self.retries!r}.")
        if not isinstance(self.delay, timedelta) or not timedelta(0) <= self.delay <= MAX_RETRY_DELAY:
            raise ValueError(f"retry_delay must be a timedelta from 0 to 15 minutes, got {self.delay!r}.")
        if isinstance(self.backoff, bool) or not isinstance(self.backoff, int | float) or self.backoff < 1:
            raise ValueError(f"retry_backoff must be a number, 1 or more, got {self.backoff!r}.")

    def delay_after(self, attempt: int) -> timedelta | None:
        """The wait before retrying a run's `attempt`-th try, if it fails; None if it was the last."""
        if attempt > self.retries:
            return None
        # Capped in seconds, before it becomes a timedelta, so a large backoff can't overflow one
        seconds = self.delay.total_seconds() * self.backoff ** min(attempt - 1, 64)
        return timedelta(seconds=min(seconds, MAX_RETRY_DELAY.total_seconds()))


class Task:
    """A task definition."""

    def __init__(
        self,
        func,
        pool_name,
        schedule: Schedule | None = None,
        run_after=None,
        upstream=None,
        failure_handler: FailureHandler | None = None,
        retries: Retries = Retries(),
        timeout: timedelta | None = DEFAULT_TIMEOUT,
        max_active: int | None = None,
        on_max_active: str = "skip",
    ):
        # run_after is the upstream task's function: each time a run of it
        # succeeds, a run of this task is queued. upstream is its Task.
        self.func = func
        self.name = func.__name__
        self.pool_name = pool_name
        self.schedule = schedule
        self.run_after = run_after
        self.upstream = upstream
        # The one that applies to this task: its own, else its pool's
        self.failure_handler = failure_handler
        # Its own settings, with any it left out taken from its pool's
        self.retries = retries
        # How long a run may take before it's stopped and failed; None for no limit
        self.timeout = timeout
        # How many of its runs may run at once; None for no limit
        self.max_active = max_active
        # What a scheduled run does when the task is at max_active: "skip" or "queue"
        self.on_max_active = on_max_active

    @property
    def qualified_name(self) -> str:
        """How tasks are referred to across the app, e.g. "default.hello"."""
        return f"{self.pool_name}.{self.name}"


POOLS = []
"""Global list of pools."""


POOL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
"""Pool names end up in cloud resource names, so they're kept to safe characters."""


class Pool:
    """A pool of workers.

    Sizing and scaling only apply when deployed; locally every pool gets one worker.

    - cpu: vCPUs per worker
    - memory: GB of memory per worker
    - disk: GB of local disk per worker, for scratch files. On Fargate this
      includes the image, and 20 GB comes free; more is billed
    - min_workers / max_workers: `min_workers=0` scales to zero when idle (cheap,
      cold starts); `min_workers>=1` stays warm (low latency)
    - idle_timeout: how long the queue must be empty before scaling down to `min_workers`
    - failure_handler: called with the `TaskRun` of each of this pool's runs that
      fails, e.g. to send an alert. A task's own `failure_handler` replaces it.
    - retries / retry_delay / retry_backoff: defaults for this pool's tasks;
      see `Pool.task()`. A task's own settings replace them.
    - timeout: how long its tasks' runs may take, unless a task sets its own; see
      `Pool.task()`. 12 hours by default; None for no limit.

    Failure handlers run on a worker in the pool, after the run is recorded as
    failed, with the project's environment variables set, so they can read
    their own secrets. What they print, and any exception they raise, goes to
    the run's log; an exception never changes the run's status.

    Permissions are backend configuration, e.g. [tool.taskbird.aws] in pyproject.toml.
    """

    pool_name: str
    tasks: list[Task]

    def __init__(
        self,
        pool_name: str,
        *,
        cpu: float = 0.25,
        memory: float = 0.5,
        disk: int = 20,
        min_workers: int = 0,
        max_workers: int = 1,
        idle_timeout: timedelta = timedelta(minutes=5),
        failure_handler: FailureHandler | None = None,
        retries: int = 0,
        retry_delay: timedelta = timedelta(minutes=1),
        retry_backoff: float = 1.0,
        timeout: timedelta | None = DEFAULT_TIMEOUT,
    ):
        if not POOL_NAME.fullmatch(pool_name):
            raise ValueError(f"Pool name {pool_name!r} may only contain letters, digits, '-' and '_'.")
        if any(pool.pool_name == pool_name for pool in POOLS):
            raise ValueError(f"Pool {pool_name!r} is already defined.")
        if not 0 <= min_workers <= max_workers or max_workers < 1:
            raise ValueError("Pools need 0 <= min_workers <= max_workers and max_workers >= 1.")
        self.pool_name = pool_name
        self.cpu = cpu
        self.memory = memory
        self.disk = disk
        self.min_workers = min_workers
        self.max_workers = max_workers
        self.idle_timeout = idle_timeout
        self.failure_handler = _check_failure_handler(failure_handler)
        self.retries = Retries(retries, retry_delay, retry_backoff)
        self.timeout = _check_timeout(timeout)
        self.tasks = []
        POOLS.append(self)

    def task(
        self,
        schedule=None,
        run_after=None,
        tz: str | None = None,
        failure_handler: FailureHandler | None = None,
        retries: int | None = None,
        retry_delay: timedelta | None = None,
        retry_backoff: float | None = None,
        timeout=...,
        max_active=...,
        on_max_active: str | None = None,
    ):
        """A decorator to define a task.

        - schedule: when to queue it, as a cron expression ("0 9 * * MON-FRI"),
          an interval (timedelta) or a single time (datetime)
        - tz: the IANA time zone cron expressions and naive datetimes are in; UTC by default
        - run_after: a task function; each successful run of it queues a run of this one
        - failure_handler: called with the `TaskRun` of each run that fails, instead of the pool's.
          With retries, only once the last attempt fails
        - retries: how many more times to try a run that raises an exception, each
          as a new run with the same inputs. The pool's (0 by default) if not given
        - retry_delay: how long to wait before the first retry, up to 15 minutes; the pool's (1 minute by default)
        - retry_backoff: what each later wait is multiplied by, e.g. 2.0 doubles it, up to
          15 minutes; the pool's (1.0, the same wait each time, by default)
        - timeout: how long a run may take, as a timedelta. A run still going after
          that is stopped, and fails with "Timed out after ..."; it counts as a failed
          attempt for retries. The pool's (12 hours by default) if not given; None for no limit
        - max_active: how many runs of this task may run at once, however they were
          queued; more wait in the queue until one finishes. 1 by default for tasks with a
          `schedule` or `run_after`, and None (no limit, beyond the pool's workers) for the rest
        - on_max_active: what a scheduled run does when it comes due while the task already
          has `max_active` runs queued, running or waiting to be retried:
          - "skip" (the default): it isn't queued, and the next time it's due is tried instead
          - "queue": it's queued, and waits its turn
          Runs queued by hand, by `enqueue()` or by `run_after` always wait their turn.
        """
        # Checked at definition, so mistakes fail at import rather than in the scheduler
        parsed = make_schedule(schedule, tz)
        _check_failure_handler(failure_handler)
        overrides = {"retries": retries, "delay": retry_delay, "backoff": retry_backoff}
        retry_settings = replace(self.retries, **{k: v for k, v in overrides.items() if v is not None})
        timeout = self.timeout if timeout is ... else _check_timeout(timeout)
        if max_active is ...:
            max_active = 1 if parsed is not None or run_after is not None else None
        _check_max_active(max_active)
        if on_max_active is not None:
            if parsed is None:
                raise ValueError("on_max_active only applies to scheduled runs, so it needs a schedule.")
            if max_active is None:
                raise ValueError("on_max_active only applies with a max_active limit; this task has none.")
        on_max_active = _check_on_max_active(on_max_active or "skip")

        def decorator(func):
            # Queue messages reference tasks by name, so names must be unique per pool
            if any(task.name == func.__name__ for task in self.tasks):
                raise ValueError(f"Task {func.__name__!r} is already defined in pool {self.pool_name!r}.")
            # Upstream tasks must already be defined, which also rules out cycles
            upstream = None
            if run_after is not None:
                upstream = next((task for pool in POOLS for task in pool.tasks if task.func is run_after), None)
                if upstream is None:
                    raise ValueError(f"run_after for {func.__name__!r} must be a task function, got {run_after!r}.")
            # Scheduled and run_after runs have no inputs, so every parameter needs a default
            if parsed is not None or run_after is not None:
                try:
                    inspect.signature(func).bind()
                except TypeError as e:
                    raise ValueError(
                        f"Task {func.__name__!r} is scheduled, so its parameters need defaults: {e}."
                    ) from e
            self.tasks.append(
                Task(
                    func,
                    self.pool_name,
                    schedule=parsed,
                    run_after=run_after,
                    upstream=upstream,
                    failure_handler=failure_handler or self.failure_handler,
                    retries=retry_settings,
                    timeout=timeout,
                    max_active=max_active,
                    on_max_active=on_max_active,
                )
            )
            return func

        return decorator

    def get_task(self, name: str) -> Task:
        """Look up a task by name."""
        for task in self.tasks:
            if task.name == name:
                return task
        raise KeyError(f"No task {name!r} in pool {self.pool_name!r}.")
