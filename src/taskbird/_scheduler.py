import time
from dataclasses import replace
from datetime import datetime, timedelta

from taskbird import Pool, Task, TaskRun
from taskbird._backend.abc import Backend, Queue, RunStore
from taskbird._inputs import check_inputs
from taskbird._runs import TERMINAL, Status, run_id_time, utcnow

UNWRITTEN_GRACE = timedelta(minutes=10)
"""How long an open runs index entry can wait for its record before it's taken for one whose writer stopped."""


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


def unfinished_runs(run_store: RunStore, pool: str, task: str, now: datetime | None = None) -> list[TaskRun]:
    """A task's runs that aren't over, oldest first: queued (or waiting to be retried), running,
    or finished but not yet settled, such as a failed run whose retry hasn't been queued yet.

    Read from the open runs index, which this tidies: entries for runs that are
    over, or whose record was never written, are removed.
    """
    now = now or utcnow()
    found = []
    for run_id in run_store.open_ids(pool, task):
        run = run_store.get(run_id)
        if run is None:
            # Indexed just before its record is written, so it may be on its way
            if now - run_id_time(run_id) > UNWRITTEN_GRACE:
                run_store.close(pool, task, run_id)
        elif run.over:
            run_store.close(pool, task, run_id)
        else:
            found.append(run)
    return found


def take_slot(run_store: RunStore, run: TaskRun, limit: int) -> bool:
    """Take one of the `limit` slots of a run's task for it, before it starts. False if they're all taken.

    A slot whose run has ended (e.g. its worker died, and the watchdog marked it
    failed) is freed when a run needs it. Taking a slot the run already holds succeeds.
    """

    def ended(run_id: str) -> bool:
        holder = run_store.get(run_id)
        return holder is None or holder.status in TERMINAL

    def take(holders: list[str]) -> list[str] | None:
        if run.run_id in holders:
            return None
        if len(holders) >= limit:
            # Only read the holders' records when they seem to fill every slot
            holders = [h for h in holders if not ended(h)]
            if len(holders) >= limit:
                return None
        return [*holders, run.run_id]

    return run.run_id in run_store.update_slots(run.pool, run.task, take)


def free_slot(run_store: RunStore, run: TaskRun) -> None:
    """Give up the slot a run holds, if it holds one."""
    run_store.update_slots(
        run.pool, run.task, lambda holders: [h for h in holders if h != run.run_id] if run.run_id in holders else None
    )


def put_queued(run_store: RunStore, queue: Queue, run: TaskRun, delay: timedelta = timedelta(0)) -> None:
    """Record a new run and queue it.

    If it can't be queued, its record is ended as failed rather than left
    queued, where it would block its task's later scheduled runs.
    """
    run_store.put(run)
    try:
        queue.put(run, delay)
    except Exception as e:
        error = f"Couldn't be queued: {e!r}"
        run_store.update(run.run_id, lambda r: replace(r.failed(error), settled=True) if not r.over else None)
        raise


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
    put_queued(backend.run_store, queue, run)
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
        """Enqueue every run that came due since the previous tick.

        Returns the runs it queued. A run whose task has `capacity_policy="skip"` and
        `max_active` unfinished runs already isn't queued or recorded; the scheduler
        only prints that it skipped it.
        """
        now = now or utcnow()
        store = self.backend.run_store
        runs = []
        for pool in self.pools:
            queue = self.backend.queue(pool.pool_name)
            for task in pool.tasks:
                scheduled_for = due_at(task, self.last_tick, now)
                if scheduled_for is None:
                    continue
                if task.max_active is not None and task.capacity_policy == "skip":
                    unfinished = unfinished_runs(store, pool.pool_name, task.name, now)
                    if len(unfinished) >= task.max_active:
                        ids = ", ".join(run.run_id for run in unfinished)
                        print(
                            f"Skipped {task.qualified_name} for {scheduled_for}: it's at max_active={task.max_active}"
                            f" with unfinished runs {ids}"
                        )
                        continue
                run = TaskRun.new(pool.pool_name, task.name, scheduled_for, scheduled=True)
                put_queued(store, queue, run)
                runs.append(run)
        self.last_tick = now
        return runs

    def loop(self, interval: float = 1.0):
        """Tick on a regular interval."""
        while True:
            self.tick()
            time.sleep(interval)
