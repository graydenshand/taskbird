import time
from datetime import datetime

from taskbird import Pool, Task, TaskRun
from taskbird._backend.abc import Backend
from taskbird._inputs import check_inputs
from taskbird._runs import Status, utcnow


def describe_schedule(task: Task) -> list[str]:
    """What triggers a task, e.g. ["every 5m", "after ingest"]; empty if it only runs when queued."""
    parts = []
    if task.schedule is not None:
        parts.append(str(task.schedule))
    if task.upstream is not None:
        parts.append(f"after {task.upstream.qualified_name}")
    return parts


def due_at(task: Task, since: datetime, now: datetime) -> datetime | None:
    """The latest time in (since, now] that `task` should have run, if any."""
    return task.schedule.due(since, now) if task.schedule is not None else None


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


def cancel_run(backend: Backend, run_id: str) -> tuple[TaskRun | None, bool]:
    """Cancel a queued or running run. Returns its record, and whether it was cancelled (False if it had finished).

    Only the record changes. A worker that claims a cancelled run's message
    skips it, and one running it sees the change on its next heartbeat and stops.
    """
    return backend.run_store.update(
        run_id, lambda r: r.cancelled() if r.status in (Status.QUEUED, Status.RUNNING) else None
    )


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
