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
