"""`taskbird.get_run()`, `runs()`, `wait()` and `get_log()`, and following a run through its retries."""

import threading
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

import taskbird
from taskbird import Status
from taskbird._enqueue import _project_backend
from taskbird._history import wait_for
from taskbird._runs import run_id_time
from taskbird._scheduler import enqueue
from taskbird._worker import Worker

NOW = timedelta(0)


@pytest.fixture
def project(tmp_path, monkeypatch, backend):
    """A project in tmp_path, so the SDK functions act on `backend`, the local target's."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "app"\n')
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TASKBIRD_TARGET", raising=False)
    monkeypatch.setattr("taskbird._history.POLL_INTERVAL", 0.01)
    _project_backend.cache_clear()
    yield
    _project_backend.cache_clear()


@pytest.fixture
def flaky(pools):
    """A task that fails until it's been called `fails + 1` times."""
    pool = taskbird.Pool("etl")
    calls = []

    @pool.task(retries=2, retry_delay=NOW)
    def ingest(fails: int = 0):
        calls.append(fails)
        print(f"call {len(calls)}")
        if len(calls) <= fails:
            raise RuntimeError("flaky")

    return pool, ingest


def test_get_run_and_get_log(project, flaky, drain):
    _, ingest = flaky
    queued = taskbird.enqueue(ingest)

    assert taskbird.get_run(queued.run_id).status is Status.QUEUED
    assert taskbird.get_log(queued) is None
    drain()

    run = taskbird.get_run(queued.run_id.upper())
    assert run.status is Status.SUCCEEDED
    assert taskbird.get_log(run) == "call 1\n"
    assert taskbird.get_run("019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d") is None
    with pytest.raises(ValueError, match="run id"):
        taskbird.get_run("../../etc/passwd")


def test_wait_waits_for_the_run(project, flaky, backend, pools):
    _, ingest = flaky
    queued = taskbird.enqueue(ingest)

    def work():
        time.sleep(0.1)
        Worker(backend, pools[0], pools).poll(timeout=0)

    threading.Thread(target=work).start()
    run = taskbird.wait(queued, timeout=5)

    assert run.run_id == queued.run_id
    assert run.status is Status.SUCCEEDED


def test_wait_follows_retries_to_the_last_attempt(project, flaky, drain, all_runs):
    _, ingest = flaky
    queued = taskbird.enqueue(ingest, fails=1)
    drain()

    run = taskbird.wait(queued.run_id, timeout=timedelta(seconds=5))

    first, second = all_runs()
    assert first.retried_by == second.run_id
    assert second.retried_by is None
    assert (run.run_id, run.attempt, run.status) == (second.run_id, 2, Status.SUCCEEDED)


def test_wait_returns_the_last_failed_attempt(project, flaky, drain):
    _, ingest = flaky
    queued = taskbird.enqueue(ingest, fails=5)
    drain()

    run = taskbird.wait(queued)

    assert (run.attempt, run.status, run.retried_by) == (3, Status.FAILED, None)
    assert "RuntimeError: flaky" in run.error


def test_wait_times_out(project, flaky):
    _, ingest = flaky
    queued = taskbird.enqueue(ingest)

    with pytest.raises(TimeoutError, match=r"etl.ingest .* is still queued after 0.05s"):
        taskbird.wait(queued, timeout=0.05)


def test_wait_for_an_unknown_run(project):
    with pytest.raises(LookupError, match="No run"):
        taskbird.wait("019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d")


def test_wait_stops_following_a_retry_that_was_never_queued(pools, backend, monkeypatch):
    pool = taskbird.Pool("etl")

    @pool.task(retries=1, retry_delay=NOW)
    def ingest():
        raise RuntimeError("down")

    worker = Worker(backend, pool, pools)
    first = enqueue(backend, pool, "ingest")

    def broken(*args, **kwargs):
        raise OSError("queue is down")

    monkeypatch.setattr(worker.queue, "put", broken)
    worker.poll(timeout=0)

    # The retry's record was written, then failed as it couldn't be queued; the link is removed
    run = backend.run_store.get(first.run_id)
    assert (run.status, run.settled, run.retried_by) == (Status.FAILED, True, None)
    assert wait_for(backend.run_store, first.run_id, timeout=1, poll_interval=0.01).run_id == first.run_id


def test_wait_follows_a_retry_whose_record_isnt_written_yet(pools, backend):
    """A failed run is settled, naming its retry, a moment before the retry's record is written."""
    pool = taskbird.Pool("etl")

    @pool.task(retries=1, retry_delay=NOW)
    def ingest(): ...

    first = enqueue(backend, pool, "ingest")
    retry = backend.run_store.get(first.run_id).retry()
    backend.run_store.update(first.run_id, lambda r: r.started().failed("boom"))
    backend.run_store.update(first.run_id, lambda r: replace(r, settled=True, retried_by=retry.run_id))

    def write_retry():
        time.sleep(0.1)
        backend.run_store.put(retry.succeeded())

    threading.Thread(target=write_retry).start()
    run = wait_for(backend.run_store, first.run_id, timeout=5, poll_interval=0.01)

    assert (run.run_id, run.status) == (retry.run_id, Status.SUCCEEDED)


def test_runs_filters_newest_first(project, pools, drain):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(fail: bool = False):
        if fail:
            raise RuntimeError("boom")

    @pool.task()
    def report(): ...

    a = taskbird.enqueue(ingest)
    b = taskbird.enqueue(ingest, fail=True)
    c = taskbird.enqueue(report)
    drain()

    def ids(found):
        return [run.run_id for run in found]

    assert ids(taskbird.runs()) == [c.run_id, b.run_id, a.run_id]
    assert ids(taskbird.runs(ingest)) == [b.run_id, a.run_id]
    assert ids(taskbird.runs("etl.ingest", status="failed")) == [b.run_id]
    assert ids(taskbird.runs("report", status=[Status.SUCCEEDED, "failed"])) == [c.run_id]
    assert ids(taskbird.runs(limit=2)) == [c.run_id, b.run_id]
    assert ids(taskbird.runs(ingest, limit=1)) == [b.run_id]
    assert taskbird.runs(since=datetime.now(UTC) + timedelta(minutes=1)) == []
    # Runs of a task that's no longer defined can still be found by name
    assert taskbird.runs("old.gone") == []

    with pytest.raises(ValueError, match="timezone-aware"):
        taskbird.runs(since=datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="until must be timezone-aware"):
        taskbird.runs(until=datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="takes a task function"):
        taskbird.runs(print)
    with pytest.raises(ValueError):
        taskbird.runs(status="exploded")


def test_inside_a_task_it_uses_the_workers_target(pools, backend, drain):
    pool = taskbird.Pool("etl")
    seen = []

    @pool.task()
    def child(): ...

    @pool.task()
    def parent():
        run = taskbird.enqueue(child)
        seen.append(taskbird.get_run(run.run_id).status)
        seen.append([r.task for r in taskbird.runs()])

    enqueue(backend, pool, "parent")
    drain()

    assert seen == [Status.QUEUED, ["child", "parent"]]


def test_runs_until_a_time(project, pools):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    runs = []
    for _ in range(3):
        runs.append(taskbird.enqueue(ingest))
        time.sleep(0.005)  # a millisecond apart at least, so each has its own time
    a, b, c = runs

    def ids(found):
        return [run.run_id for run in found]

    # Run ids sort by when they were created (to the millisecond), so a window can end before any run
    assert ids(taskbird.runs(until=run_id_time(c.run_id))) == [b.run_id, a.run_id]
    assert ids(taskbird.runs(since=run_id_time(b.run_id), until=run_id_time(c.run_id))) == [b.run_id]
    assert taskbird.runs(until=timedelta(minutes=1)) == []


def test_s3_listing_stops_at_until():
    from taskbird._backend.aws import RUNS_PREFIX, S3RunStore
    from taskbird._runs import TaskRun, utcnow

    runs = []
    for _ in range(3):
        runs.append(TaskRun.new("etl", "ingest", utcnow()).run_id)
        time.sleep(0.005)
    pages_read = []

    class Paginator:
        def paginate(self, Bucket, Prefix, StartAfter):
            for i, run_id in enumerate(runs):
                if RUNS_PREFIX + run_id > StartAfter:
                    pages_read.append(i)
                    yield {"Contents": [{"Key": f"{RUNS_PREFIX}{run_id}.json"}]}

    class S3:
        def get_paginator(self, name):
            return Paginator()

    store = S3RunStore(S3(), "bucket")

    assert store.list_ids(run_id_time(runs[0]), until=run_id_time(runs[1])) == [runs[0]]
    assert pages_read == [0, 1]  # not the third: listing stops at the first run past `until`
    assert store.list_ids(run_id_time(runs[1])) == runs[1:]


def test_runs_since_none_finds_all_history(pools, backend, monkeypatch):
    from taskbird._runs import TaskRun, run_id_floor

    created = datetime(2020, 1, 1, tzinfo=UTC)
    run = TaskRun.new("default", "report", created)
    # An id from 2020: uuid7 ids start with their creation time
    old = replace(run, run_id=run_id_floor(created) + run.run_id[13:])
    backend.run_store.put(old)
    monkeypatch.setattr("taskbird._enqueue.current_backend", lambda: backend)

    assert taskbird.runs() == []
    assert [run.run_id for run in taskbird.runs(since=None)] == [old.run_id]
