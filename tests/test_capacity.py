"""max_active= and capacity_policy=: how many runs of a task may run at once, and what scheduled runs do beyond that."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from test_lost_runs import FakeS3

import taskbird
from taskbird import Status
from taskbird._backend.aws import S3RunStore
from taskbird._runs import TaskRun, run_id_floor, utcnow
from taskbird._scheduler import Scheduler, enqueue, free_slot, put_queued, take_slot, unfinished_runs
from taskbird._worker import Worker

T0 = datetime(2026, 1, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


@pytest.fixture
def ticks(pools, backend):
    """Tick the scheduler an hour on from the last tick (from T0), returning the runs it queued."""
    scheduler = Scheduler(backend, pools, last_tick=T0)
    hours = iter(range(1, 1000))

    def tick():
        return scheduler.tick(T0 + next(hours) * HOUR)

    return tick


@pytest.fixture(autouse=True)
def no_hold(backend):
    """Runs that have to wait go straight back on the queue, so tests can claim them again at once."""
    backend.hold_interval = 0


def start(backend, run: TaskRun) -> TaskRun:
    """Claim a queued run's message, take its slot and mark it running, as a worker busy with it would."""
    message = backend.queue(run.pool).get(timeout=0)
    assert message.run.run_id == run.run_id
    assert take_slot(backend.run_store, run, 10)
    return backend.run_store.update(run.run_id, lambda r: r.started())[0]


def finish(backend, run: TaskRun) -> TaskRun:
    finished = backend.run_store.update(run.run_id, lambda r: replace(r.succeeded(), settled=True))[0]
    free_slot(backend.run_store, finished)
    return finished


def status(backend, run: TaskRun) -> Status:
    return backend.run_store.get(run.run_id).status


def test_defaults():
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def scheduled(): ...

    @pool.task(run_after=scheduled)
    def downstream(): ...

    @pool.task()
    def manual(): ...

    assert [(t.max_active, t.capacity_policy) for t in pool.tasks] == [(1, "skip"), (1, "skip"), (None, "skip")]


def test_settings_are_checked():
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR, max_active=3, capacity_policy="queue")
    def sync(): ...

    @pool.task(schedule=HOUR, max_active=None)
    def poll(): ...

    @pool.task(max_active=4)
    def transcribe(video_id: str): ...

    assert (pool.get_task("sync").max_active, pool.get_task("sync").capacity_policy) == (3, "queue")
    assert pool.get_task("poll").max_active is None
    assert pool.get_task("transcribe").max_active == 4
    with pytest.raises(ValueError, match="capacity_policy must be one of"):
        pool.task(schedule=HOUR, capacity_policy="allow")
    with pytest.raises(ValueError, match="needs a schedule"):
        pool.task(max_active=1, capacity_policy="skip")
    with pytest.raises(ValueError, match="only applies with a max_active limit"):
        pool.task(schedule=HOUR, max_active=None, capacity_policy="queue")
    for bad in (0, -1, 1.5, True, "2"):
        with pytest.raises(ValueError, match="max_active must be"):
            pool.task(max_active=bad)


# capacity_policy="skip": the scheduler doesn't queue runs past max_active


def test_skip_is_the_default_and_records_nothing(pools, backend, ticks, drain, all_runs, capsys):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    assert first.status is Status.QUEUED and first.scheduled
    start(backend, first)

    assert ticks() == []
    out = capsys.readouterr().out
    assert f"Skipped etl.sync for {T0 + 2 * HOUR}: it's at max_active=1 with unfinished runs {first.run_id}" in out

    finish(backend, first)
    [third] = ticks()
    assert third.scheduled_for == T0 + 3 * HOUR
    drain()
    # The skipped time left no record
    assert [run.run_id for run in all_runs()] == [first.run_id, third.run_id]


def test_skip_while_queued_doesnt_pile_up(pools, backend, ticks):
    """A pool scaled to zero, or busy with other tasks: one run waits, the rest are skipped."""
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    ticks()
    assert [run for _ in range(3) for run in ticks()] == []
    assert backend.queue("etl").counts() == (1, 0)


def test_skip_up_to_max_active(pools, backend, ticks):
    pool = taskbird.Pool("etl", max_workers=3)

    @pool.task(schedule=HOUR, max_active=2)
    def sync(): ...

    [first] = ticks()
    assert len(ticks()) == 1
    assert ticks() == []
    finish(backend, first)
    assert len(ticks()) == 1


def test_skip_counts_a_pending_retry(pools, backend, ticks):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR, retries=1, retry_delay=timedelta(minutes=15))
    def sync():
        raise RuntimeError("flaky")

    [first] = ticks()
    Worker(backend, pool).poll(timeout=0)
    assert status(backend, first) is Status.FAILED
    [retry] = unfinished_runs(backend.run_store, "etl", "sync")
    assert retry.retry_of == first.run_id and retry.scheduled

    assert ticks() == []


def test_skip_counts_a_failed_run_not_yet_settled(pools, backend, ticks):
    """Its retry may be about to be queued."""
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    start(backend, first)
    backend.run_store.update(first.run_id, lambda r: r.failed("lost"))

    assert ticks() == []


def test_skip_counts_runs_queued_by_hand(pools, backend, ticks):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    manual = enqueue(backend, pool, "sync")
    assert not manual.scheduled
    assert ticks() == []


def test_cancelled_and_finished_runs_dont_count(pools, backend, ticks, drain):
    pool = taskbird.Pool("etl")

    @pool.task(schedule=HOUR)
    def sync(): ...

    [first] = ticks()
    backend.run_store.update(first.run_id, lambda r: r.cancelled())
    [second] = ticks()
    assert second.status is Status.QUEUED
    drain()
    [third] = ticks()
    assert backend.run_store.open_ids("etl", "sync") == [third.run_id]


# Workers: a run past max_active waits on the queue, however it was queued


def test_a_run_waits_for_a_slot(pools, backend, ticks):
    pool = taskbird.Pool("etl", max_workers=2)
    ran = []

    @pool.task(schedule=HOUR, capacity_policy="queue")
    def sync():
        ran.append(True)

    [first] = ticks()
    start(backend, first)  # on another worker
    [second] = ticks()

    worker = Worker(backend, pool)
    worker.poll(timeout=0)
    # Back on the queue, still queued
    assert ran == []
    assert status(backend, second) is Status.QUEUED
    assert backend.queue("etl").counts() == (1, 1)  # waiting, and the first run's claimed message

    finish(backend, first)
    worker.poll(timeout=0)
    assert ran == [True]
    assert status(backend, second) is Status.SUCCEEDED
    # Its slot is free again
    assert backend.run_store.update_slots("etl", "sync", lambda holders: None) == []


def test_queue_runs_a_backlog_one_at_a_time(pools, backend, ticks, drain):
    pool = taskbird.Pool("etl")
    ran = []

    @pool.task(schedule=HOUR, capacity_policy="queue")
    def sync():
        ran.append(True)

    queued = [run for _ in range(3) for run in ticks()]
    assert len(queued) == 3
    drain()
    assert len(ran) == 3


def test_runs_queued_by_hand_wait_too(pools, backend, ticks):
    pool = taskbird.Pool("etl", max_workers=2)

    @pool.task(schedule=HOUR)
    def sync(): ...

    [scheduled] = ticks()
    start(backend, scheduled)
    manual = enqueue(backend, pool, "sync")
    worker = Worker(backend, pool)
    worker.poll(timeout=0)
    assert status(backend, manual) is Status.QUEUED
    finish(backend, scheduled)
    worker.poll(timeout=0)
    assert status(backend, manual) is Status.SUCCEEDED


def test_run_after_runs_wait_too(pools, backend):
    pool = taskbird.Pool("etl", max_workers=2)

    @pool.task()
    def extract(): ...

    @pool.task(run_after=extract)
    def load(): ...

    running = enqueue(backend, pool, "load")
    start(backend, running)
    worker = Worker(backend, pool)
    enqueue(backend, pool, "extract")
    worker.poll(timeout=0)  # extract succeeds, and queues load
    [waiting] = [run for run in unfinished_runs(backend.run_store, "etl", "load") if run.run_id != running.run_id]
    worker.poll(timeout=0)
    assert status(backend, waiting) is Status.QUEUED


def test_no_limit_runs_alongside(pools, backend):
    pool = taskbird.Pool("etl", max_workers=2)

    @pool.task()
    def transcribe(video_id: str): ...

    first = enqueue(backend, pool, "transcribe", inputs={"video_id": "a"})
    start(backend, first)
    second = enqueue(backend, pool, "transcribe", inputs={"video_id": "b"})
    Worker(backend, pool).poll(timeout=0)
    assert status(backend, second) is Status.SUCCEEDED


def test_a_limit_bounds_runs_queued_by_hand(pools, backend):
    pool = taskbird.Pool("etl", max_workers=5)

    @pool.task(max_active=2)
    def transcribe(video_id: str): ...

    runs = [enqueue(backend, pool, "transcribe", inputs={"video_id": str(i)}) for i in range(3)]
    for run in runs[:2]:
        start(backend, run)
    Worker(backend, pool).poll(timeout=0)
    assert status(backend, runs[2]) is Status.QUEUED
    finish(backend, runs[0])
    Worker(backend, pool).poll(timeout=0)
    assert status(backend, runs[2]) is Status.SUCCEEDED


def test_a_run_that_fails_frees_its_slot(pools, backend, drain):
    pool = taskbird.Pool("etl")

    @pool.task(max_active=1)
    def sync():
        raise RuntimeError("boom")

    enqueue(backend, pool, "sync")
    drain()
    assert backend.run_store.update_slots("etl", "sync", lambda holders: None) == []


# Slots


def test_slots(backend):
    store = backend.run_store
    a, b, c = (TaskRun.new("etl", "sync", utcnow()) for _ in range(3))
    for run in (a, b, c):
        store.put(run)

    assert take_slot(store, a, 2)
    assert take_slot(store, a, 2)  # already holds one
    assert take_slot(store, b, 2)
    assert not take_slot(store, c, 2)
    free_slot(store, a)
    assert take_slot(store, c, 2)


def test_a_slot_held_by_a_run_that_ended_is_freed(backend):
    """e.g. its worker died mid-run, and the watchdog marked it failed."""
    store = backend.run_store
    lost, waiting = TaskRun.new("etl", "sync", utcnow()), TaskRun.new("etl", "sync", utcnow())
    store.put(lost.started())
    store.put(waiting)
    assert take_slot(store, lost, 1)
    assert not take_slot(store, waiting, 1)  # still running

    store.update(lost.run_id, lambda r: r.failed("The worker running this task stopped"))
    assert take_slot(store, waiting, 1)
    assert store.update_slots("etl", "sync", lambda holders: None) == [waiting.run_id]


def test_s3_slots_are_taken_with_a_conditional_write():
    s3 = FakeS3()
    store = S3RunStore(s3, "bucket")
    a, b = TaskRun.new("etl", "sync", utcnow()), TaskRun.new("etl", "sync", utcnow())
    store.put(a.started())
    store.put(b.started())
    # Another worker takes the only slot just as this one writes
    s3.hook_prefix = "slots/"
    s3.before_put = lambda: store.update_slots("etl", "sync", lambda holders: [*holders, a.run_id])

    assert not take_slot(store, b, 1)
    assert store.update_slots("etl", "sync", lambda holders: None) == [a.run_id]
    free_slot(store, a)
    assert take_slot(store, b, 1)


# The open runs index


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


def test_records_from_before_scheduled_load():
    run = TaskRun.new("etl", "sync", utcnow())
    data = run.to_json().replace(', "scheduled": false', "")
    assert '"scheduled"' not in data
    assert TaskRun.from_json(data) == run
