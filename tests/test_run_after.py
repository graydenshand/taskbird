import pytest

import taskbird
from taskbird import Status
from taskbird._scheduler import enqueue
from taskbird._worker import Worker


@pytest.fixture
def drain(backend, pools, all_runs):
    """Run every pool's worker until no runs are left queued."""

    def drain():
        workers = [Worker(backend, pool, pools) for pool in pools]
        for _ in range(100):
            if all(run.status is not Status.QUEUED for run in all_runs()):
                return
            for worker in workers:
                worker.poll(timeout=0)
        raise AssertionError("runs are still queued after 100 rounds")

    return drain


def test_run_after_must_be_a_defined_task(pools):
    pool = taskbird.Pool("default")

    with pytest.raises(ValueError, match="must be a task function"):

        @pool.task(run_after=print)
        def report(): ...


def test_success_queues_downstream_in_another_pool(pools, backend, drain, all_runs):
    calls = []
    etl, reports = taskbird.Pool("etl"), taskbird.Pool("reports")

    @etl.task()
    def ingest():
        calls.append("ingest")

    @reports.task(run_after=ingest)
    def report():
        calls.append("report")

    upstream = enqueue(backend, etl, "ingest")
    drain()

    assert calls == ["ingest", "report"]
    downstream = next(run for run in all_runs() if run.task == "report")
    assert downstream.pool == "reports"
    assert downstream.status is Status.SUCCEEDED
    assert downstream.triggered_by == upstream.run_id


def test_chains_and_fans_out(pools, backend, drain, all_runs):
    calls = []
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest():
        calls.append("ingest")

    @pool.task(run_after=ingest)
    def report_a():
        calls.append("report_a")

    @pool.task(run_after=ingest)
    def report_b():
        calls.append("report_b")

    @pool.task(run_after=report_a)
    def publish():
        calls.append("publish")

    enqueue(backend, pool, "ingest")
    drain()

    assert sorted(calls) == ["ingest", "publish", "report_a", "report_b"]
    assert calls.index("publish") > calls.index("report_a")


def test_failure_queues_nothing(pools, backend, drain, all_runs):
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest():
        raise RuntimeError("boom")

    @pool.task(run_after=ingest)
    def report(): ...

    enqueue(backend, pool, "ingest")
    drain()

    assert [(run.task, run.status) for run in all_runs()] == [("ingest", Status.FAILED)]


def test_one_failed_enqueue_doesnt_stop_the_rest(pools, backend, all_runs, monkeypatch, capsys):
    # Defined first, so its enqueue fails before the other one is tried
    broken = taskbird.Pool("broken")
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest(): ...

    @broken.task(run_after=ingest)
    def report_a(): ...

    @pool.task(run_after=ingest)
    def report_b(): ...

    real_queue = backend.queue

    def queue(pool_name):
        if pool_name == "broken":
            raise RuntimeError("queue is down")
        return real_queue(pool_name)

    enqueue(backend, pool, "ingest")
    monkeypatch.setattr(backend, "queue", queue)
    Worker(backend, pool, pools).poll(timeout=0)

    statuses = {run.task: run.status for run in all_runs()}
    assert statuses == {"ingest": Status.SUCCEEDED, "report_b": Status.QUEUED}
    assert "Couldn't queue broken.report_a" in capsys.readouterr().err
