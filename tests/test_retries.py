import json
from datetime import timedelta

import pytest

import taskbird
from taskbird import Retries, Status
from taskbird._backend import local
from taskbird._backend.aws import SQSQueue
from taskbird._runs import TaskRun, utcnow
from taskbird._scheduler import enqueue
from taskbird._worker import Worker

NOW = timedelta(0)


def test_succeeds_on_a_later_attempt(pools, backend, drain, all_runs):
    calls = []
    pool = taskbird.Pool("etl")

    @pool.task(retries=3, retry_delay=NOW)
    def ingest(path: str):
        calls.append(path)
        if len(calls) < 3:
            raise RuntimeError("flaky")

    first = enqueue(backend, pool, "ingest", inputs={"path": "a.csv"})
    drain()

    assert calls == ["a.csv"] * 3
    runs = all_runs()
    assert [(run.attempt, run.status) for run in runs] == [
        (1, Status.FAILED),
        (2, Status.FAILED),
        (3, Status.SUCCEEDED),
    ]
    # Each attempt is its own run, linked to the one before, with the same inputs and schedule
    assert [run.retry_of for run in runs] == [None, runs[0].run_id, runs[1].run_id]
    assert [run.first_attempt for run in runs] == [None, first.run_id, first.run_id]
    assert runs[0].run_id == first.run_id
    assert all(run.inputs == {"path": "a.csv"} for run in runs)
    assert all(run.scheduled_for == first.scheduled_for for run in runs)
    assert "RuntimeError: flaky" in backend.run_store.get_log(runs[0].run_id)


def test_gives_up_after_retries_and_calls_handler_once(pools, backend, drain, all_runs):
    seen = []
    pool = taskbird.Pool("etl", failure_handler=seen.append)

    @pool.task(retries=2, retry_delay=NOW)
    def ingest():
        raise RuntimeError("down")

    enqueue(backend, pool, "ingest")
    drain()

    runs = all_runs()
    assert [(run.attempt, run.status) for run in runs] == [(1, Status.FAILED), (2, Status.FAILED), (3, Status.FAILED)]
    # Only the last attempt's failure reaches the handler
    assert [run.run_id for run in seen] == [runs[-1].run_id]
    assert seen[0].attempt == 3


def test_downstream_queued_once_after_the_success(pools, backend, drain, all_runs):
    calls = []
    pool = taskbird.Pool("etl")

    @pool.task(retries=2, retry_delay=NOW)
    def ingest():
        calls.append("ingest")
        if calls.count("ingest") == 1:
            raise RuntimeError("flaky")

    @pool.task(run_after=ingest)
    def report():
        calls.append("report")

    enqueue(backend, pool, "ingest")
    drain()

    assert calls == ["ingest", "ingest", "report"]
    succeeded = next(run for run in all_runs() if run.task == "ingest" and run.status is Status.SUCCEEDED)
    [downstream] = [run for run in all_runs() if run.task == "report"]
    assert downstream.triggered_by == succeeded.run_id


def test_retry_keeps_what_triggered_the_run(pools, backend, drain, all_runs):
    pool = taskbird.Pool("etl")

    @pool.task(retries=1, retry_delay=NOW)
    def ingest():
        raise RuntimeError("down")

    first = enqueue(backend, pool, "ingest", triggered_by="019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d")
    drain()

    assert [run.triggered_by for run in all_runs()] == [first.triggered_by] * 2


def test_no_retries_by_default(pools, backend, drain, all_runs):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest():
        raise RuntimeError("down")

    enqueue(backend, pool, "ingest")
    drain()

    assert len(all_runs()) == 1


def test_pool_default_and_task_override(pools, backend, drain, all_runs):
    pool = taskbird.Pool("etl", retries=1, retry_delay=NOW)

    @pool.task()
    def inherits():
        raise RuntimeError("down")

    @pool.task(retries=0)
    def never():
        raise RuntimeError("down")

    @pool.task(retries=2)
    def more():
        raise RuntimeError("down")

    for name in ("inherits", "never", "more"):
        enqueue(backend, pool, name)
    drain()

    attempts = {}
    for run in all_runs():
        attempts[run.task] = attempts.get(run.task, 0) + 1
    assert attempts == {"inherits": 2, "never": 1, "more": 3}
    # Settings a task leaves out come from its pool
    assert pool.get_task("more").retries == Retries(2, NOW, 1.0)


def test_removed_task_is_not_retried(pools, backend, all_runs):
    pool = taskbird.Pool("etl", retries=3, retry_delay=NOW)

    @pool.task()
    def ingest(): ...

    enqueue(backend, pool, "ingest")
    pool.tasks.clear()  # renamed or removed since the run was queued
    Worker(backend, pool, pools).poll(timeout=0)

    [run] = all_runs()
    assert run.status is Status.FAILED


def test_waits_retry_delay(pools, backend, all_runs, monkeypatch):
    clock = [1_000_000.0]
    monkeypatch.setattr(local.time, "time", lambda: clock[0])
    pool = taskbird.Pool("etl")

    @pool.task(retries=1, retry_delay=timedelta(minutes=2))
    def ingest():
        raise RuntimeError("down")

    enqueue(backend, pool, "ingest")
    worker = Worker(backend, pool, pools)
    worker.poll(timeout=0)
    [_, retry] = all_runs()
    assert retry.status is Status.QUEUED

    clock[0] += 119
    worker.poll(timeout=0)
    assert backend.run_store.get(retry.run_id).status is Status.QUEUED

    clock[0] += 1
    worker.poll(timeout=0)
    assert backend.run_store.get(retry.run_id).status is Status.FAILED


def test_delayed_runs_come_out_when_due(backend, monkeypatch):

    clock = [1_000_000.0]
    monkeypatch.setattr(local.time, "time", lambda: clock[0])
    queue = backend.queue("etl")
    late, soon, now = (TaskRun.new("etl", "ingest", utcnow()) for _ in range(3))
    queue.put(late, timedelta(seconds=90))
    queue.put(soon, timedelta(seconds=30))
    queue.put(now)

    assert queue.get(timeout=0).run.run_id == now.run_id
    assert queue.get(timeout=0) is None
    clock[0] += 30
    assert queue.get(timeout=0).run.run_id == soon.run_id
    assert queue.get(timeout=0) is None
    assert queue.counts() == (0, 2)  # delayed runs aren't counted as queued, as in SQS
    clock[0] += 60
    assert queue.get(timeout=0).run.run_id == late.run_id


def test_backoff_grows_and_stops_at_15_minutes():
    retries = Retries(5, timedelta(minutes=1), 3.0)

    delays = [retries.delay_after(attempt) for attempt in range(1, 7)]

    assert delays == [timedelta(minutes=m) for m in (1, 3, 9, 15, 15)] + [None]
    assert Retries(1000, timedelta(minutes=1), 10.0).delay_after(1000) == timedelta(minutes=15)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"retries": -1}, "retries must be"),
        ({"retries": 1.5}, "retries must be"),
        ({"retries": True}, "retries must be"),
        ({"retry_delay": 60}, "retry_delay must be"),
        ({"retry_delay": timedelta(minutes=16)}, "retry_delay must be"),
        ({"retry_delay": timedelta(seconds=-1)}, "retry_delay must be"),
        ({"retry_backoff": 0.5}, "retry_backoff must be"),
    ],
)
def test_bad_settings_fail_at_definition(pools, options, message):
    with pytest.raises(ValueError, match=message):
        taskbird.Pool("etl", **options)

    pool = taskbird.Pool("other")
    with pytest.raises(ValueError, match=message):

        @pool.task(**options)
        def ingest(): ...


def test_redelivered_finished_run_is_not_run_again(pools, backend, all_runs):
    """A worker that finished a run but died before the ack: the redelivery finishes the job without re-running it."""
    calls = []
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest():
        calls.append("ingest")

    @pool.task(run_after=ingest)
    def report():
        calls.append("report")

    run = enqueue(backend, pool, "ingest")
    backend.run_store.put(run.started().succeeded())  # recorded, then the worker stopped

    worker = Worker(backend, pool, pools)
    worker.poll(timeout=0)
    worker.poll(timeout=0)

    assert calls == ["report"]
    assert [r.task for r in all_runs()] == ["ingest", "report"]


def test_sqs_delay_seconds():
    sent = []

    class FakeSQS:
        def send_message(self, **kwargs):
            sent.append(kwargs)

    queue = SQSQueue(FakeSQS(), "https://sqs.example/etl")
    run = TaskRun.new("etl", "ingest", utcnow())
    queue.put(run)
    queue.put(run, timedelta(seconds=90.5))

    assert [m["DelaySeconds"] for m in sent] == [0, 91]


def test_ui_shows_attempts(pools, backend, drain, ui):
    pool = taskbird.Pool("etl")

    @pool.task(retries=1, retry_delay=NOW)
    def ingest():
        raise RuntimeError("down")

    first = enqueue(backend, pool, "ingest")
    drain()

    response, body = ui("/api/runs")
    assert response.status == 200
    retry, original = json.loads(body)["runs"]
    assert (original["run_id"], original["attempt"], original["retry_of"]) == (first.run_id, 1, None)
    assert (retry["attempt"], retry["retry_of"]) == (2, first.run_id)
