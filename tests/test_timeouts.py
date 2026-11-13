"""Timeouts and cancelling runs, with a worker in this process.

A worker in-process can't stop its task's thread, so these tests check that
the run is ended and its result discarded; test_start.py covers worker
processes that exit to stop their task.
"""

import threading
import time
from datetime import timedelta

import pytest
from click.testing import CliRunner

import taskbird
from taskbird import Status
from taskbird._scheduler import cancel_run, enqueue
from taskbird._worker import Worker
from taskbird.cli import Project, cancel

FAST = 0.02  # heartbeat interval, in seconds


@pytest.fixture
def fast(backend):
    """Workers beat, and check their run, every few milliseconds."""
    backend.heartbeat_interval = FAST
    return backend


def wait_for(condition, seconds=5.0):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("timed out waiting")
        time.sleep(0.01)


def in_background(worker: Worker) -> threading.Thread:
    thread = threading.Thread(target=worker.poll, kwargs={"timeout": 0})
    thread.start()
    return thread


def test_timeout_settings(pools):
    pool = taskbird.Pool("etl", timeout=timedelta(hours=1))

    @pool.task()
    def inherits(): ...

    @pool.task(timeout=timedelta(minutes=5))
    def shorter(): ...

    @pool.task(timeout=None)
    def unlimited(): ...

    assert pool.get_task("inherits").timeout == timedelta(hours=1)
    assert pool.get_task("shorter").timeout == timedelta(minutes=5)
    assert pool.get_task("unlimited").timeout is None
    # 12 hours unless a pool says otherwise
    assert taskbird.Pool("other").timeout == timedelta(hours=12)


@pytest.mark.parametrize("timeout", [0, 60, timedelta(0), timedelta(seconds=-1)])
def test_bad_timeouts_fail_at_definition(pools, timeout):
    with pytest.raises(ValueError, match="timeout must be"):
        taskbird.Pool("etl", timeout=timeout)
    pool = taskbird.Pool("ok")
    with pytest.raises(ValueError, match="timeout must be"):

        @pool.task(timeout=timeout)
        def ingest(): ...


def test_timed_out_run_fails_and_calls_handler_once(pools, fast, all_runs):
    seen = []
    release = threading.Event()
    pool = taskbird.Pool("etl", failure_handler=seen.append)

    @pool.task(timeout=timedelta(milliseconds=50))
    def hang():
        print("waiting on the network")
        release.wait(5)

    queued = enqueue(fast, pool, "hang")
    worker = Worker(fast, pool, pools)
    thread = in_background(worker)
    wait_for(lambda: fast.run_store.get(queued.run_id).status is Status.FAILED)
    release.set()
    thread.join()
    worker.poll(timeout=0)  # the settle message the timeout queued; settled already

    [run] = all_runs()
    assert run.status is Status.FAILED
    assert run.error == "Timed out after 0.05s"
    assert run.settled
    log = fast.run_store.get_log(run.run_id)
    assert "waiting on the network" in log
    assert "taskbird: Timed out after 0.05s." in log
    assert [r.run_id for r in seen] == [run.run_id]
    assert fast.run_store.heartbeats() == []


def test_timed_out_run_is_retried(pools, fast, all_runs):
    calls = []
    pool = taskbird.Pool("etl")

    @pool.task(timeout=timedelta(milliseconds=50), retries=1, retry_delay=timedelta(0))
    def hang():
        calls.append(1)
        if len(calls) == 1:
            time.sleep(0.3)

    enqueue(fast, pool, "hang")
    worker = Worker(fast, pool, pools)
    for _ in range(3):
        worker.poll(timeout=0)

    assert [(run.attempt, run.status) for run in all_runs()] == [(1, Status.FAILED), (2, Status.SUCCEEDED)]


def test_timeout_none_runs_as_long_as_it_takes(pools, fast, all_runs):
    pool = taskbird.Pool("etl", timeout=timedelta(milliseconds=10))

    @pool.task(timeout=None)
    def slow():
        time.sleep(0.1)

    enqueue(fast, pool, "slow")
    Worker(fast, pool, pools).poll(timeout=0)

    [run] = all_runs()
    assert run.status is Status.SUCCEEDED


def test_cancelled_queued_run_never_starts(pools, backend, all_runs):
    calls, seen = [], []
    pool = taskbird.Pool("etl", failure_handler=seen.append)

    @pool.task()
    def ingest():
        calls.append(1)

    queued = enqueue(backend, pool, "ingest")
    run, cancelled = cancel_run(backend, queued.run_id)
    assert cancelled
    Worker(backend, pool, pools).poll(timeout=0)

    [run] = all_runs()
    assert run.status is Status.CANCELLED
    assert run.finished_at is not None
    assert calls == [] and seen == []
    assert backend.queue("etl").counts() == (0, 0)


def test_cancel_running_run(pools, fast, all_runs):
    seen = []
    started, release = threading.Event(), threading.Event()
    pool = taskbird.Pool("etl", retries=3, failure_handler=seen.append)

    @pool.task()
    def slow():
        print("working")
        started.set()
        release.wait(5)

    @pool.task(run_after=slow)
    def after(): ...

    queued = enqueue(fast, pool, "slow")
    thread = in_background(Worker(fast, pool, pools))
    started.wait(5)
    _, cancelled = cancel_run(fast, queued.run_id)
    assert cancelled
    wait_for(lambda: "it was cancelled" in (fast.run_store.get_log(queued.run_id) or ""))
    release.set()
    thread.join()

    # Not retried, no handler, nothing queued after it, and the task's success is discarded
    [run] = all_runs()
    assert run.status is Status.CANCELLED
    assert seen == []
    assert "working" in fast.run_store.get_log(run.run_id)


def test_finished_run_cant_be_cancelled(pools, backend, drain):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    queued = enqueue(backend, pool, "ingest")
    drain()

    run, cancelled = cancel_run(backend, queued.run_id)
    assert not cancelled
    assert run.status is Status.SUCCEEDED


def test_cancel_command(pools, backend, tmp_path):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    queued = enqueue(backend, pool, "ingest")
    project = Project(root=tmp_path, app="app", name=None, pools=pools)

    result = CliRunner().invoke(cancel, [queued.run_id], obj=project)
    assert result.exit_code == 0, result.output
    assert result.output == f"Cancelled etl.ingest {queued.run_id}.\n"

    result = CliRunner().invoke(cancel, [queued.run_id], obj=project)
    assert result.exit_code == 1
    assert "has already finished (cancelled)" in result.output


def test_run_delivered_twice_runs_once(pools, backend, all_runs):
    calls = []
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest():
        calls.append(1)

    queued = enqueue(backend, pool, "ingest")
    backend.queue("etl").put(queued)  # e.g. SQS delivering a message twice
    worker = Worker(backend, pool, pools)
    worker.poll(timeout=0)
    worker.poll(timeout=0)

    assert calls == [1]
    assert [run.status for run in all_runs()] == [Status.SUCCEEDED]
