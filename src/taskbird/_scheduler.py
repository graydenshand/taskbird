import math
import time
from datetime import UTC, datetime, timedelta

from taskbird import Pool, Task, TaskRun
from taskbird._backend.abc import Backend
from taskbird._inputs import check_inputs
from taskbird._runs import utcnow


def _duration(td: timedelta) -> str:
    seconds = int(td.total_seconds())
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds % size == 0 and seconds >= size:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def describe_schedule(task: Task) -> list[str]:
    """What triggers a task, e.g. ["every 5m", "after ingest"]; empty if it only runs when queued."""
    parts = []
    if task.run_every is not None:
        parts.append(f"every {_duration(task.run_every)}")
    if task.run_once is not None:
        parts.append(f"once at {task.run_once.isoformat()}")
    if task.upstream is not None:
        parts.append(f"after {task.upstream.qualified_name}")
    return parts


def due_at(task: Task, since: datetime, now: datetime) -> datetime | None:
    """The latest time in (since, now] that `task` should have run, if any.

    Derived from the schedule alone, so a scheduler needs no memory beyond
    the time of its previous tick (e.g. a lambda invoked once a minute).
    """
    if task.run_once is not None:
        # Naive datetimes are interpreted as local time
        run_once = task.run_once.astimezone(UTC)
        if since < run_once <= now:
            return run_once
    if task.run_every is not None:
        # Slots are aligned to the epoch; only the latest missed slot runs
        interval = task.run_every.total_seconds()
        slot = math.floor(now.timestamp() / interval) * interval
        if slot > since.timestamp():
            return datetime.fromtimestamp(slot, UTC)
    return None


def enqueue(
    backend: Backend,
    pool: Pool,
    task_name: str,
    triggered_by: str | None = None,
    inputs: dict | None = None,
) -> TaskRun:
    """Queue a run of a task right away, outside its schedule, with `inputs` as its keyword arguments."""
    # KeyError for unknown tasks and InputError for bad inputs, before anything is written
    inputs = check_inputs(pool.get_task(task_name), inputs or {})
    queue = backend.queue(pool.pool_name)
    run = TaskRun.new(pool.pool_name, task_name, utcnow(), triggered_by, inputs)
    backend.run_store.put(run)
    queue.put(run)
    backend.wake(pool, 1)
    return run


def downstream(pools: list[Pool], upstream: Task) -> list[tuple[Pool, Task]]:
    """The tasks with `run_after=upstream`, and their pools, in any pool."""
    return [(pool, task) for pool in pools for task in pool.tasks if task.run_after is upstream.func]


def find_task(pools: list[Pool], ref: str) -> tuple[Pool, Task]:
    """The task `ref` names, and its pool: "<pool>.<task>", or just "<task>" if only one pool has it.

    Neither pool nor task names can contain ".", so the split is unambiguous.
    Raises LookupError if there's no such task, or a bare name is in several pools.
    """
    pool_name, _, task_name = ref.rpartition(".")
    matches = [
        (pool, task)
        for pool in pools
        if not pool_name or pool.pool_name == pool_name
        for task in pool.tasks
        if task.name == task_name
    ]
    if not matches:
        raise LookupError(f"No task {ref!r}.")
    if len(matches) > 1:
        names = ", ".join(task.qualified_name for _, task in matches)
        raise LookupError(f"Task {ref!r} is in several pools; use one of {names}.")
    return matches[0]


class Scheduler:
    """Enqueues task runs according to their scheduling rules."""

    def __init__(self, backend: Backend, pools: list[Pool], last_tick: datetime | None = None):
        self.backend = backend
        self.pools = pools
        self.last_tick = last_tick or utcnow()

    def tick(self, now: datetime | None = None) -> list[TaskRun]:
        """Enqueue every run that came due since the previous tick."""
        now = now or utcnow()
        runs = []
        for pool in self.pools:
            queue = self.backend.queue(pool.pool_name)
            for task in pool.tasks:
                scheduled_for = due_at(task, self.last_tick, now)
                if scheduled_for is None:
                    continue
                run = TaskRun.new(pool.pool_name, task.name, scheduled_for)
                self.backend.run_store.put(run)
                queue.put(run)
                runs.append(run)
        self.last_tick = now
        return runs

    def loop(self, interval: float = 1.0):
        """Tick on a regular interval."""
        while True:
            self.tick()
            time.sleep(interval)
