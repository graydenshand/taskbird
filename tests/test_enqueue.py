from datetime import UTC, datetime

import pytest

import taskbird
from taskbird import Status
from taskbird._backend.local import LocalBackend
from taskbird._enqueue import _project_backend
from taskbird._scheduler import enqueue as enqueue_run


def test_a_task_queues_a_task_in_another_pool(pools, backend, drain, all_runs):
    calls = []
    small, big = taskbird.Pool("small"), taskbird.Pool("big")

    @big.task()
    def transcribe():
        calls.append("transcribe")

    @small.task()
    def check():
        calls.append("check")
        taskbird.enqueue(transcribe)

    caller = enqueue_run(backend, small, "check")
    drain()

    assert calls == ["check", "transcribe"]
    queued = next(run for run in all_runs() if run.task == "transcribe")
    assert queued.pool == "big"
    assert queued.status is Status.SUCCEEDED
    assert queued.triggered_by == caller.run_id


def test_a_task_can_queue_itself_again(pools, backend, drain, all_runs):
    pool = taskbird.Pool("default")
    remaining = [2]

    @pool.task()
    def countdown():
        remaining[0] -= 1
        if remaining[0] > 0:
            taskbird.enqueue(countdown)

    enqueue_run(backend, pool, "countdown")
    drain()

    assert [run.status for run in all_runs()] == [Status.SUCCEEDED, Status.SUCCEEDED]


def test_runs_queued_before_a_failure_are_kept(pools, backend, drain, all_runs):
    pool = taskbird.Pool("default")

    @pool.task()
    def report(): ...

    @pool.task()
    def check():
        taskbird.enqueue(report)
        raise RuntimeError("boom")

    enqueue_run(backend, pool, "check")
    drain()

    assert {run.task: run.status for run in all_runs()} == {"check": Status.FAILED, "report": Status.SUCCEEDED}


def test_only_task_functions_can_be_queued(pools):
    taskbird.Pool("default")

    with pytest.raises(ValueError, match="takes a task function"):
        taskbird.enqueue(print)


def test_outside_a_worker_it_queues_on_the_projects_target(pools, tmp_path, monkeypatch):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "app"\n')
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TASKBIRD_TARGET", raising=False)
    _project_backend.cache_clear()
    pool = taskbird.Pool("default")

    @pool.task()
    def report(): ...

    run = taskbird.enqueue(report)

    store = LocalBackend(tmp_path / ".taskbird").run_store
    assert store.list_ids(datetime.fromtimestamp(0, UTC)) == [run.run_id]
    assert store.get(run.run_id).triggered_by is None
