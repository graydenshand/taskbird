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


def test_the_scheduler_lambda_queues_runs_from_enqueue_events(pools, backend, drain, all_runs):
    from taskbird._backend.aws import scheduler_handler

    received = []
    pool = taskbird.Pool("default")

    @pool.task()
    def reply(key: str):
        received.append(key)

    handler = scheduler_handler(backend, pools)
    result = handler({"taskbird": "enqueue", "task": "default.reply", "inputs": {"key": "inbox/1"}})
    drain()

    [run] = all_runs()
    assert result == {"queued": [run.run_id]}
    assert received == ["inbox/1"]


@pytest.mark.parametrize(
    ("event", "error"),
    [
        ({"taskbird": "enqueue", "task": "default.missing"}, LookupError),
        ({"taskbird": "enqueue", "task": "default.reply", "inputs": {"nope": 1}}, taskbird.InputError),
        ({"taskbird": "dequeue", "task": "default.reply"}, ValueError),
        ({"taskbird": "enqueue", "task": "default.reply", "input": {}}, ValueError),
    ],
)
def test_bad_enqueue_events_fail_the_invocation(pools, backend, all_runs, event, error):
    from taskbird._backend.aws import scheduler_handler

    pool = taskbird.Pool("default")

    @pool.task()
    def reply(key: str): ...

    with pytest.raises(error):
        scheduler_handler(backend, pools)(event)
    assert all_runs() == []
