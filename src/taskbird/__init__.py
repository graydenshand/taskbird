"""Python Orchestration.

```python
import os

import taskbird

pool = taskbird.Pool('default')

@pool.task(schedule=timedelta(minutes=5))
def check_the_weather():
    if raining():
        print("Still raining")
    else:
        # SDK provides hooks for common functionality like notifications
        taskbird.notify.send_email("It's not raining anymore!", "admin@acme.co")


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
from datetime import timedelta

from ._attachments import attach
from ._enqueue import enqueue
from ._inputs import InputError
from ._runs import Status, TaskRun
from ._schedule import Schedule, make_schedule

__all__ = ["POOLS", "InputError", "Pool", "Status", "Task", "TaskRun", "attach", "enqueue"]


class Task:
    """A task definition."""

    def __init__(self, func, pool_name, schedule: Schedule | None = None, run_after=None, upstream=None):
        # run_after is the upstream task's function: each time a run of it
        # succeeds, a run of this task is queued. upstream is its Task.
        self.func = func
        self.name = func.__name__
        self.pool_name = pool_name
        self.schedule = schedule
        self.run_after = run_after
        self.upstream = upstream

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
        self.tasks = []
        POOLS.append(self)

    def task(self, schedule=None, run_after=None, tz: str | None = None):
        """A decorator to define a task.

        - schedule: when to queue it, as a cron expression ("0 9 * * MON-FRI"),
          an interval (timedelta) or a single time (datetime)
        - tz: the IANA time zone cron expressions and naive datetimes are in; UTC by default
        - run_after: a task function; each successful run of it queues a run of this one
        """
        # Checked at definition, so mistakes fail at import rather than in the scheduler
        parsed = make_schedule(schedule, tz)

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
