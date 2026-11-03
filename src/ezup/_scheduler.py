import math
import time
from datetime import UTC, datetime

from ezup import Pool, Task, TaskRun
from ezup._backend.abc import Backend
from ezup._runs import utcnow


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
    backend: Backend, pool: Pool, task_name: str, triggered_by: str | None = None
) -> TaskRun:
    """Queue a run of a task right away, outside its schedule."""
    pool.get_task(task_name)  # KeyError for unknown tasks, before anything is written
    queue = backend.queue(pool.pool_name)
    run = TaskRun.new(pool.pool_name, task_name, utcnow(), triggered_by)
    backend.run_store.put(run)
    queue.put(run)
    backend.wake(pool, 1)
    return run


def downstream(pools: list[Pool], upstream: Task) -> list[tuple[Pool, Task]]:
    """The tasks with `run_after=upstream`, and their pools, in any pool."""
    return [
        (pool, task) for pool in pools for task in pool.tasks if task.run_after is upstream.func
    ]


def find_task_pool(pools: list[Pool], task_name: str, pool_name: str | None = None) -> Pool:
    """The pool that has a task named `task_name`.

    Raises LookupError if there's no such task, or several pools have one and
    `pool_name` doesn't say which.
    """
    candidates = [pool for pool in pools if pool_name is None or pool.pool_name == pool_name]
    matches = [pool for pool in candidates if any(task.name == task_name for task in pool.tasks)]
    if not matches:
        raise LookupError(f"No task named {task_name!r}.")
    if len(matches) > 1:
        names = ", ".join(pool.pool_name for pool in matches)
        raise LookupError(f"Task {task_name!r} is in several pools ({names}); pass a pool.")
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
