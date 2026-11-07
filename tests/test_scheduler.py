from datetime import UTC, datetime, timedelta

import taskbird
from taskbird._scheduler import Scheduler, due_at

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def test_run_every_is_due_once_per_slot(pools):
    pool = taskbird.Pool("default")

    @pool.task(run_every=timedelta(minutes=5))
    def job(): ...

    task = pool.get_task("job")
    assert due_at(task, T0, T0 + timedelta(minutes=4)) is None
    assert due_at(task, T0, T0 + timedelta(minutes=5)) == T0 + timedelta(minutes=5)
    # Only the latest missed slot runs
    assert due_at(task, T0, T0 + timedelta(minutes=17)) == T0 + timedelta(minutes=15)


def test_run_once_is_due_in_its_window(pools):
    pool = taskbird.Pool("default")

    @pool.task(run_once=T0 + timedelta(minutes=1))
    def job(): ...

    task = pool.get_task("job")
    assert due_at(task, T0, T0 + timedelta(minutes=2)) == T0 + timedelta(minutes=1)
    assert due_at(task, T0 + timedelta(minutes=1), T0 + timedelta(minutes=2)) is None


def test_tick_queues_due_runs(pools, backend):
    pool = taskbird.Pool("default")

    @pool.task(run_every=timedelta(minutes=1))
    def job(): ...

    @pool.task()
    def unscheduled(): ...

    runs = Scheduler(backend, pools, last_tick=T0).tick(T0 + timedelta(minutes=1))
    assert [run.task for run in runs] == ["job"]
    assert backend.run_store.get(runs[0].run_id) == runs[0]
