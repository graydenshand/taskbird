"""overlap=: what a scheduled run does while an earlier run of its task hasn't finished."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from test_lost_runs import FakeS3

import taskbird
from taskbird import Status
from taskbird._backend.aws import S3RunStore
from taskbird._runs import TaskRun, run_id_floor, utcnow
from taskbird._scheduler import Scheduler, enqueue, put_queued, unfinished_runs
from taskbird._worker import Worker

T0 = datetime(2026, 1, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


@pytest.fixture
def ticks(pools, backend):
    """Tick the scheduler n hours on from T0, returning the runs it recorded for each tick."""
    scheduler = Scheduler(backend, pools, last_tick=T0)
    hours = iter(range(1, 1000))

    def tick():
        return scheduler.tick(T0 + next(hours) * HOUR)

    return tick


def start(backend, run: TaskRun) -> TaskRun:
    """Claim a queued run's message and mark it running, as a worker busy with it would."""
    message = backend.queue(run.pool).get(timeout=0)
    assert message.run.run_id == run.run_id
    return backend.run_store.update(run.run_id, lambda r: r.started())[0]


def finish(backend, run: TaskRun) -> TaskRun:
    return backend.run_store.update(run.run_id, lambda r: replace(r.succeeded(), settled=True))[0]


def test_skip_is_the_default_and_records_skipped_runs(pools, backend, ticks, drain, all_runs):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    assert pool.get_task("sync").overlap == "skip"
    [first] = ticks()
    assert first.status is Status.QUEUED and first.scheduled
    start(backend, first)

    [skipped] = ticks()
    assert skipped.status is Status.SKIPPED
    assert skipped.blocked_by == first.run_id
    assert skipped.scheduled_for == T0 + 2 * HOUR
    assert backend.run_store.get(skipped.run_id) == skipped
    assert skipped.over

    finish(backend, first)
    [third] = ticks()
    assert third.status is Status.QUEUED
    drain()
    assert [run.status for run in all_runs()] == [Status.SUCCEEDED, Status.SKIPPED, Status.SUCCEEDED]


def test_skip_while_queued_doesnt_pile_up(pools, backend, ticks):
    """A pool scaled to zero, or busy with other tasks: one run waits, the rest are skipped."""
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    later = [run for _ in range(3) for run in ticks()]
    assert [run.status for run in later] == [Status.SKIPPED] * 3
    assert {run.blocked_by for run in later} == {first.run_id}
    assert backend.queue("etl").counts() == (1, 0)


def test_skip_counts_a_pending_retry(pools, backend, ticks):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR, retries=1, retry_delay=timedelta(minutes=15))
    def sync():
        raise RuntimeError("flaky")

    [first] = ticks()
    Worker(backend, pool).poll(timeout=0)
    assert backend.run_store.get(first.run_id).status is Status.FAILED
    [retry] = unfinished_runs(backend.run_store, "etl", "sync")
    assert retry.retry_of == first.run_id and retry.scheduled

    [skipped] = ticks()
    assert skipped.status is Status.SKIPPED
    assert skipped.blocked_by == retry.run_id


def test_skip_counts_a_failed_run_not_yet_settled(pools, backend, ticks):
    """Its retry may be about to be queued."""
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    start(backend, first)
    backend.run_store.update(first.run_id, lambda r: r.failed("lost"))

    [skipped] = ticks()
    assert skipped.status is Status.SKIPPED


def test_skip_counts_runs_queued_by_hand(pools, backend, ticks):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    manual = enqueue(backend, pool, "sync")
    assert not manual.scheduled
    [skipped] = ticks()
    assert skipped.blocked_by == manual.run_id


def test_runs_queued_by_hand_are_never_skipped_or_held(pools, backend, ticks):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR, overlap="queue")
    def sync(): ...

    [scheduled] = ticks()
    start(backend, scheduled)
    manual = enqueue(backend, pool, "sync")
    Worker(backend, pool).poll(timeout=0)
    assert backend.run_store.get(manual.run_id).status is Status.SUCCEEDED


def test_cancelled_and_finished_runs_dont_block(pools, backend, ticks, drain):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    backend.run_store.update(first.run_id, lambda r: r.cancelled())
    [second] = ticks()
    assert second.status is Status.QUEUED
    drain()
    [third] = ticks()
    assert third.status is Status.QUEUED
    assert backend.run_store.open_ids("etl", "sync") == [third.run_id]


def test_queue_holds_a_run_until_the_one_before_finishes(pools, backend, ticks):
    backend.hold_interval = 0
    pool = taskbird.Pool("etl", max_workers=2)
    ran = []

    @pool.task(schedule=HOUR, overlap="queue")
    def sync():
        ran.append(True)

    [first] = ticks()
    start(backend, first)  # on another worker
    [second] = ticks()
    assert second.status is Status.QUEUED

    worker = Worker(backend, pool)
    worker.poll(timeout=0)
    # Back on the queue, still queued
    assert ran == []
    assert backend.run_store.get(second.run_id).status is Status.QUEUED
    assert backend.queue("etl").counts() == (1, 1)  # held, and the first run's claimed message

    finish(backend, first)
    worker.poll(timeout=0)
    assert ran == [True]
    assert backend.run_store.get(second.run_id).status is Status.SUCCEEDED


def test_queue_runs_a_backlog_in_order(pools, backend, ticks, drain, all_runs):
    backend.hold_interval = 0
    pool = taskbird.Pool("etl")
    ran = []

    @pool.task(schedule=HOUR, overlap="queue")
    def sync():
        ran.append(True)

    queued = [run for _ in range(3) for run in ticks()]
    assert all(run.status is Status.QUEUED for run in queued)
    drain()
    assert len(ran) == 3


def test_queue_waits_for_an_earlier_runs_retry(pools, backend, ticks):
    """A retry keeps its run's place, so a later scheduled run waits for it."""
    backend.hold_interval = 0
    pool = taskbird.Pool("etl")
    calls = []

    @pool.task(schedule=HOUR, overlap="queue", retries=1, retry_delay=timedelta(minutes=15))
    def sync():
        calls.append(True)
        if len(calls) == 1:
            raise RuntimeError("flaky")

    [first] = ticks()
    worker = Worker(backend, pool)
    worker.poll(timeout=0)  # fails, and its retry waits 15 minutes
    assert backend.run_store.get(first.run_id).status is Status.FAILED
    [second] = ticks()
    worker.poll(timeout=0)
    assert backend.run_store.get(second.run_id).status is Status.QUEUED
    assert len(calls) == 1


def test_allow_runs_alongside(pools, backend, ticks):
    pool = taskbird.Pool("etl", max_workers=2, overlap="allow")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    start(backend, first)
    [second] = ticks()
    assert second.status is Status.QUEUED
    Worker(backend, pool).poll(timeout=0)
    assert backend.run_store.get(second.run_id).status is Status.SUCCEEDED


def test_overlap_settings():
    pool = taskbird.Pool("etl", overlap="queue")

    @pool.task(schedule=HOUR)
    def inherits(): ...

    @pool.task(schedule=HOUR, overlap="allow")
    def own(): ...

    assert pool.get_task("inherits").overlap == "queue"
    assert pool.get_task("own").overlap == "allow"
    with pytest.raises(ValueError, match="overlap must be one of"):
        pool.task(schedule=HOUR, overlap="wait")
    with pytest.raises(ValueError, match="overlap must be one of"):
        taskbird.Pool("other", overlap="nope")
    with pytest.raises(ValueError, match="needs a schedule"):
        pool.task(overlap="skip")


def test_unfinished_runs_tidies_the_index(backend):
    store = backend.run_store
    over = TaskRun.new("etl", "sync", utcnow())
    store.put(over)
    # Its writer stopped before closing it
    store.put(over.cancelled())
    (store.open_dir / "etl" / "sync" / over.run_id).touch()
    running = TaskRun.new("etl", "sync", utcnow()).started()
    store.put(running)
    # Indexed, but its record was never written: kept while it may be on its way
    fresh = TaskRun.new("etl", "sync", utcnow()).run_id
    stale = run_id_floor(utcnow() - timedelta(hours=1)) + "-7000-8000-000000000000"
    for run_id in (fresh, stale):
        (store.open_dir / "etl" / "sync" / run_id).touch()

    assert unfinished_runs(store, "etl", "sync") == [running]
    assert store.open_ids("etl", "sync") == sorted([running.run_id, fresh])


def test_a_run_that_cant_be_queued_isnt_left_open(backend):
    class Broken:
        def put(self, run, delay=timedelta(0)):
            raise ConnectionError("SQS is down")

    run = TaskRun.new("etl", "sync", utcnow(), scheduled=True)
    with pytest.raises(ConnectionError):
        put_queued(backend.run_store, Broken(), run)
    stored = backend.run_store.get(run.run_id)
    assert stored.status is Status.FAILED and stored.over
    assert "SQS is down" in stored.error
    assert backend.run_store.open_ids("etl", "sync") == []


def test_s3_open_runs_index():
    s3 = FakeS3()
    store = S3RunStore(s3, "bucket")
    first, second = (TaskRun.new("etl", "sync", utcnow()) for _ in range(2))
    store.put(first)
    store.put(second)
    store.put(TaskRun.new("etl", "other", utcnow()))
    assert store.open_ids("etl", "sync") == [first.run_id, second.run_id]

    store.update(first.run_id, lambda r: r.started())
    assert store.open_ids("etl", "sync") == [first.run_id, second.run_id]
    store.update(first.run_id, lambda r: r.started().failed("boom"))
    assert store.open_ids("etl", "sync") == [first.run_id, second.run_id]  # not settled yet
    store.update(first.run_id, lambda r: replace(r, settled=True))
    assert store.open_ids("etl", "sync") == [second.run_id]
    store.update(second.run_id, lambda r: r.cancelled())
    assert store.open_ids("etl", "sync") == []
    # A skipped run is over from the start, so never indexed
    store.put(TaskRun.new("etl", "sync", utcnow()).skipped("x"))
    assert store.open_ids("etl", "sync") == []


def test_records_from_before_overlap_load():
    run = TaskRun.new("etl", "sync", utcnow())
    data = run.to_json().replace(', "scheduled": false, "blocked_by": null', "")
    assert "blocked_by" not in data
    assert TaskRun.from_json(data) == run
