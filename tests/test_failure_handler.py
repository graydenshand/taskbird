import os

import pytest

import taskbird
from taskbird import Status, _env
from taskbird._backend.local import FileEnvStore
from taskbird._scheduler import enqueue
from taskbird._worker import Worker


@pytest.fixture(autouse=True)
def clean_environ(monkeypatch):
    """Workers set variables in os.environ; each test starts and ends without them."""
    monkeypatch.setattr(os, "environ", os.environ.copy())
    _env._shadowed.clear()
    yield
    _env.reset()


def test_pool_handler_called_with_failed_run(pools, backend, drain):
    seen = []
    pool = taskbird.Pool("etl", failure_handler=lambda run: seen.append((run, backend.run_store.get(run.run_id))))

    @pool.task()
    def ingest(path: str):
        raise RuntimeError("boom")

    queued = enqueue(backend, pool, "ingest", inputs={"path": "a.csv"})
    drain()

    [(run, stored)] = seen
    assert run.run_id == queued.run_id
    assert (run.pool, run.task, run.inputs) == ("etl", "ingest", {"path": "a.csv"})
    assert run.status is Status.FAILED
    assert "RuntimeError: boom" in run.error
    assert run.finished_at is not None
    # The record is already marked failed when the handler runs
    assert stored.status is Status.FAILED


def test_not_called_on_success(pools, backend, drain):
    seen = []
    pool = taskbird.Pool("etl", failure_handler=seen.append)

    @pool.task()
    def ingest(): ...

    enqueue(backend, pool, "ingest")
    drain()

    assert seen == []


def test_task_handler_replaces_pools(pools, backend, drain):
    calls = []
    pool = taskbird.Pool("etl", failure_handler=lambda run: calls.append(("pool", run.task)))

    @pool.task(failure_handler=lambda run: calls.append(("task", run.task)))
    def ingest():
        raise RuntimeError("boom")

    @pool.task()
    def load():
        raise RuntimeError("boom")

    enqueue(backend, pool, "ingest")
    enqueue(backend, pool, "load")
    drain()

    assert calls == [("task", "ingest"), ("pool", "load")]


def test_task_handler_without_pool_handler(pools, backend, drain):
    seen = []
    pool = taskbird.Pool("etl")

    @pool.task(failure_handler=seen.append)
    def ingest():
        raise RuntimeError("boom")

    @pool.task()
    def load():
        raise RuntimeError("boom")

    enqueue(backend, pool, "ingest")
    enqueue(backend, pool, "load")
    drain()

    assert [run.task for run in seen] == ["ingest"]


def test_removed_task_gets_pools_handler(pools, backend):
    seen = []
    pool = taskbird.Pool("etl", failure_handler=seen.append)

    @pool.task()
    def ingest(): ...

    queued = enqueue(backend, pool, "ingest")
    pool.tasks.clear()  # renamed or removed since the run was queued
    Worker(backend, pool, pools).poll(timeout=0)

    assert [run.run_id for run in seen] == [queued.run_id]
    assert "KeyError" in seen[0].error


def test_handler_exception_is_logged_and_run_stays_failed(pools, backend, drain, all_runs, capsys):
    def broken(run):
        print("sending alert")
        raise ValueError("webhook down")

    pool = taskbird.Pool("etl", failure_handler=broken)

    @pool.task()
    def ingest():
        print("ingesting")
        raise RuntimeError("boom")

    queued = enqueue(backend, pool, "ingest")
    drain()

    [run] = all_runs()
    assert run.status is Status.FAILED
    assert "RuntimeError: boom" in run.error
    assert "webhook down" not in run.error
    log = backend.run_store.get_log(queued.run_id)
    # The task's output and traceback come first, then the handler's
    assert log.index("ingesting") < log.index("RuntimeError: boom") < log.index("sending alert")
    assert "failure handler test_handler_exception_is_logged_and_run_stays_failed.<locals>.broken raised" in log
    assert "ValueError: webhook down" in log
    assert "ValueError: webhook down" in capsys.readouterr().err


def test_handler_sees_project_variables(pools, backend, tmp_path):
    env = FileEnvStore(tmp_path / "env.json")
    env.put("SLACK_WEBHOOK_URL", "https://hooks.example/abc", secret=True)
    seen = []
    pool = taskbird.Pool("etl", failure_handler=lambda run: seen.append(os.environ.get("SLACK_WEBHOOK_URL")))

    @pool.task()
    def ingest():
        raise RuntimeError("boom")

    enqueue(backend, pool, "ingest")
    Worker(backend, pool, pools, env=env).poll(timeout=0)

    assert seen == ["https://hooks.example/abc"]


def test_handler_can_enqueue(pools, backend, drain, all_runs):
    pool = taskbird.Pool("etl")

    @pool.task()
    def cleanup(): ...

    @pool.task(failure_handler=lambda run: taskbird.enqueue(cleanup))
    def ingest():
        raise RuntimeError("boom")

    failed = enqueue(backend, pool, "ingest")
    drain()

    queued = next(run for run in all_runs() if run.task == "cleanup")
    assert queued.status is Status.SUCCEEDED
    assert queued.triggered_by == failed.run_id


def test_handler_must_be_callable(pools):
    with pytest.raises(ValueError, match="failure_handler must be a function"):
        taskbird.Pool("etl", failure_handler="admin@acme.co")

    pool = taskbird.Pool("other")
    with pytest.raises(ValueError, match="failure_handler must be a function"):

        @pool.task(failure_handler="admin@acme.co")
        def ingest(): ...
