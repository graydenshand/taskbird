import json

import pytest

import taskbird
from taskbird import Status, TaskRun
from taskbird._backend.aws import AWSBackend, fargate_price
from taskbird._runs import utcnow
from taskbird._scheduler import enqueue as enqueue_run


def test_runs_cost_their_run_time_at_the_backends_price(pools, backend, drain, all_runs, monkeypatch):
    pool = taskbird.Pool("default", cpu=1, memory=2)

    @pool.task()
    def job(): ...

    @pool.task()
    def broken():
        raise RuntimeError("boom")

    monkeypatch.setattr(backend, "hourly_price", lambda p: 3600.0 if p is pool else None, raising=False)
    enqueue_run(backend, pool, "job")
    enqueue_run(backend, pool, "broken")
    drain()

    runs = all_runs()
    assert [run.status for run in runs] == [Status.SUCCEEDED, Status.FAILED]
    for run in runs:
        # At $1 a second, the cost is the run time in seconds
        assert run.cost == pytest.approx((run.finished_at - run.started_at).total_seconds())


def test_local_runs_have_no_cost(pools, backend, drain, all_runs):
    pool = taskbird.Pool("default")

    @pool.task()
    def job(): ...

    enqueue_run(backend, pool, "job")
    drain()
    assert all_runs()[0].cost is None


def test_records_from_before_costs_load():
    run = TaskRun.new("default", "job", utcnow())
    data = json.loads(run.to_json())
    del data["cost"]
    assert TaskRun.from_json(json.dumps(data)).cost is None


def test_fargate_price():
    assert fargate_price(1, 2, "X86_64") == pytest.approx(0.04048 + 2 * 0.004445)
    assert fargate_price(0.25, 0.5, "ARM64") < fargate_price(0.25, 0.5, "X86_64")


def test_aws_only_prices_fargate_workers(pools, monkeypatch):
    pool = taskbird.Pool("default")
    aws = AWSBackend.__new__(AWSBackend)
    monkeypatch.delenv("ECS_AGENT_URI", raising=False)
    assert aws.hourly_price(pool) is None
    monkeypatch.setenv("ECS_AGENT_URI", "http://169.254.170.2/api/task")
    monkeypatch.setattr("platform.machine", lambda: "aarch64")
    assert aws.hourly_price(pool) == fargate_price(0.25, 0.5, "ARM64")


def test_fargate_price_counts_disk_beyond_the_free_20_gb():
    base = fargate_price(1, 2, "X86_64")
    assert fargate_price(1, 2, "X86_64", disk=20) == base
    assert fargate_price(1, 2, "X86_64", disk=120) == pytest.approx(base + 100 * 0.000111)


def test_aws_prices_a_pools_disk(pools, monkeypatch):
    pool = taskbird.Pool("default", disk=100)
    aws = AWSBackend.__new__(AWSBackend)
    monkeypatch.setenv("ECS_AGENT_URI", "http://169.254.170.2/api/task")
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    assert aws.hourly_price(pool) == fargate_price(0.25, 0.5, "X86_64", 100)
