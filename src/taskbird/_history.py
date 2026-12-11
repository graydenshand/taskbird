"""Looking up runs: `taskbird.get_run()`, `runs()`, `wait()` and `get_log()`, and what the CLI and UI share with them.

The SDK functions act where `taskbird.enqueue()` does: inside a task, on the
worker's target; elsewhere, on the project's target, like the CLI.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Collection
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from taskbird._runs import RUN_ID, Status, TaskRun, run_id_time, utcnow

if TYPE_CHECKING:
    from taskbird._backend.abc import RunStore

DEFAULT_SINCE = timedelta(days=1)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
DEFAULT_LIMIT = 100
# How often `wait()` reads a run's record, in seconds
POLL_INTERVAL = 2.0
# Fetching runs one request each is slow against S3 unless done in parallel
FETCH_THREADS = 16
# With filters, records are fetched this many at a time, newest first, until enough match
BATCH = 64
# How long a failed run can go unsettled, or a retry's record unwritten, before `wait()` stops
# expecting them, e.g. for records from before runs were settled
SETTLE_GRACE = timedelta(minutes=10)

_executor: ThreadPoolExecutor | None = None
_executor_lock = threading.Lock()


def _fetcher() -> ThreadPoolExecutor:
    global _executor
    with _executor_lock:
        if _executor is None:
            _executor = ThreadPoolExecutor(FETCH_THREADS, thread_name_prefix="taskbird-fetch")
        return _executor


def find_runs(
    run_store: RunStore,
    since: datetime,
    *,
    until: datetime | None = None,
    pool: str | None = None,
    task: str | None = None,
    statuses: Collection[Status] | None = None,
    limit: int | None = None,
    get: Callable[[str], TaskRun | None] | None = None,
) -> list[TaskRun]:
    """Runs created at or after `since` and before `until` (if given), newest first: up to `limit` of those in `pool`, of `task` and with
    one of `statuses`, where given.

    Records are read with `get` (the store's by default), e.g. to read cached ones.
    """
    get = get or run_store.get
    ids = run_store.list_ids(since, until)[::-1]
    filtered = pool is not None or task is not None or statuses
    if not filtered and limit is not None:
        ids = ids[:limit]

    def matches(run: TaskRun | None) -> bool:
        return (
            run is not None
            and (pool is None or run.pool == pool)
            and (task is None or run.task == task)
            and (not statuses or run.status in statuses)
        )

    batch = BATCH if filtered else max(len(ids), 1)
    found = []
    for start in range(0, len(ids), batch):
        found.extend(run for run in _fetcher().map(get, ids[start : start + batch]) if matches(run))
        if limit is not None and len(found) >= limit:
            return found[:limit]
    return found


def _done(run: TaskRun, now: datetime) -> bool:
    """Whether a run has finished, and, if it failed, whether it's been retried or not is decided."""
    if run.status in (Status.SUCCEEDED, Status.CANCELLED):
        return True
    if run.status is Status.FAILED:
        return run.settled or now - run.finished_at > SETTLE_GRACE
    return False


def wait_for(
    run_store: RunStore,
    run_id: str,
    timeout: float | None = None,
    poll_interval: float | None = None,
    on_retry: Callable[[TaskRun], object] | None = None,
) -> TaskRun:
    """Wait until a run has finished, following it through its retries, and return its last attempt's record.

    `on_retry` is called with each failed attempt that's retried. Raises
    LookupError if there's no such run, and TimeoutError if it's still going
    after `timeout` seconds.
    """
    poll_interval = POLL_INTERVAL if poll_interval is None else poll_interval
    deadline = None if timeout is None else time.monotonic() + timeout
    retried: TaskRun | None = None  # the failed attempt `run_id` retries, once following one
    while True:
        record = run_store.get(run_id)
        now = utcnow()
        if record is None:
            if retried is None:
                raise LookupError(f"No run {run_id}.")
            # Settled before its retry is written; and a retry that couldn't be queued is unlinked
            again = run_store.get(retried.run_id)
            if again is None or again.retried_by != run_id or now - run_id_time(run_id) > SETTLE_GRACE:
                return again or retried
        elif _done(record, now):
            if record.status is Status.FAILED and record.retried_by:
                if on_retry is not None:
                    on_retry(record)
                retried, run_id = record, record.retried_by
                continue
            return record
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                where = f"{record.pool}.{record.task} {run_id} is still {record.status.value}" if record else run_id
                raise TimeoutError(f"{where} after {timeout:g}s.")
            time.sleep(min(poll_interval, remaining))
        else:
            time.sleep(poll_interval)


# SDK


def _run_id(run: TaskRun | str) -> str:
    run_id = run.run_id if isinstance(run, TaskRun) else run
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id.strip().lower()):
        raise ValueError(f"Expected a TaskRun or a run id, got {run!r}.")
    return run_id.strip().lower()


def _store() -> RunStore:
    from taskbird._enqueue import current_backend

    return current_backend().run_store


def get_run(run_id: str) -> TaskRun | None:
    """The latest record of a run, by its id; None if there's no such run.

    ```python
    run = taskbird.enqueue(ingest, path="data/2026-11.csv")
    ...
    run = taskbird.get_run(run.run_id)
    print(run.status)
    ```
    """
    return _store().get(_run_id(run_id))


def runs(
    task: Callable | str | None = None,
    *,
    status: Status | str | Collection[Status | str] | None = None,
    since: datetime | timedelta | None = DEFAULT_SINCE,
    until: datetime | timedelta | None = None,
    limit: int | None = DEFAULT_LIMIT,
) -> list[TaskRun]:
    """Recent runs, newest first.

    - task: only runs of this task: a task function, or its name as "<pool>.<task>"
    - status: only runs with this status, or one of these
    - since: only runs created since then: a datetime, or a timedelta before now; None for all history. The last
      day by default
    - until: only runs created before then: a datetime, or a timedelta before now. Up to now by default
    - limit: at most this many; None for all of them

    ```python
    failed = taskbird.runs(ingest, status="failed", since=timedelta(days=7))
    ```
    """
    pool_name = task_name = None
    if task is not None:
        pool_name, task_name = _task_ref(task)
    statuses = None
    if status is not None:
        statuses = {Status(s) for s in ([status] if isinstance(status, str) else status)}
    since = EPOCH if since is None else _when("since", since)
    until = None if until is None else _when("until", until)
    if limit is not None and limit < 1:
        raise ValueError(f"limit must be 1 or more, or None, got {limit!r}.")
    return find_runs(_store(), since, until=until, pool=pool_name, task=task_name, statuses=statuses, limit=limit)


def _when(name: str, when: datetime | timedelta) -> datetime:
    """`runs()`'s `since` or `until`: a timezone-aware datetime, or a timedelta before now."""
    if isinstance(when, timedelta):
        return utcnow() - when
    if when.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware, e.g. datetime(2026, 11, 1, tzinfo=UTC), or a timedelta.")
    return when


def _task_ref(task: Callable | str) -> tuple[str, str]:
    """The pool and task names `task` refers to."""
    from taskbird._enqueue import find_task_function
    from taskbird._scheduler import find_task

    if isinstance(task, str):
        pool_name, _, task_name = task.rpartition(".")
        if pool_name:
            # Not looked up, so runs of a task that's since been removed can still be found
            return pool_name, task_name
        from taskbird._enqueue import current_pools

        _, found = find_task(current_pools(), task)
        return found.pool_name, found.name
    pool, found = find_task_function(task, "taskbird.runs()")
    return pool.pool_name, found.name


def wait(
    run: TaskRun | str, timeout: float | timedelta | None = None, *, poll_interval: float | None = None
) -> TaskRun:
    """Wait for a run to finish, and return its final record.

    A failed run that's retried is followed to its retries, so this returns
    the last attempt: check its `status`, and `attempt` for how many there
    were. Raises TimeoutError if the run is still going after `timeout`
    (seconds, or a timedelta), and LookupError if there's no such run.

    ```python
    run = taskbird.wait(taskbird.enqueue(ingest, path="data/2026-11.csv"), timeout=600)
    if run.status is not taskbird.Status.SUCCEEDED:
        print(run.error)
    ```

    Inside a task, this holds up its worker while it waits, so waiting on a
    run in the same pool can wait forever if the pool has no other worker free.
    """
    if isinstance(timeout, timedelta):
        timeout = timeout.total_seconds()
    return wait_for(_store(), _run_id(run), timeout, poll_interval)


def get_log(run: TaskRun | str) -> str | None:
    """A run's captured output, as saved so far; None if none has been saved.

    While a task is running its output is saved every few seconds, so the
    last few seconds may be missing until it finishes.
    """
    return _store().get_log(_run_id(run))
