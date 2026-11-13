from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

import taskbird
from taskbird._schedule import Cron, make_schedule
from taskbird._scheduler import Scheduler, describe_schedule, due_at

T0 = datetime(2026, 1, 1, tzinfo=UTC)  # a Thursday
NY = ZoneInfo("America/New_York")


def test_interval_is_due_once_per_slot(pools):
    pool = taskbird.Pool("default")

    @pool.task(schedule=timedelta(minutes=5))
    def job(): ...

    task = pool.get_task("job")
    assert due_at(task, T0, T0 + timedelta(minutes=4)) is None
    assert due_at(task, T0, T0 + timedelta(minutes=5)) == T0 + timedelta(minutes=5)
    # Only the latest missed slot runs
    assert due_at(task, T0, T0 + timedelta(minutes=17)) == T0 + timedelta(minutes=15)


def test_once_is_due_in_its_window(pools):
    pool = taskbird.Pool("default")

    @pool.task(schedule=T0 + timedelta(minutes=1))
    def job(): ...

    task = pool.get_task("job")
    assert due_at(task, T0, T0 + timedelta(minutes=2)) == T0 + timedelta(minutes=1)
    assert due_at(task, T0 + timedelta(minutes=1), T0 + timedelta(minutes=2)) is None


def test_naive_datetimes_are_in_tz():
    assert make_schedule(datetime(2026, 7, 1, 9)).at == datetime(2026, 7, 1, 9, tzinfo=UTC)
    assert make_schedule(datetime(2026, 7, 1, 9), tz="America/New_York").at == datetime(2026, 7, 1, 13, tzinfo=UTC)


def test_cron_is_due_at_its_latest_time_in_the_window():
    cron = Cron("*/15 * * * *")
    assert cron.due(T0, T0 + timedelta(minutes=14)) is None
    assert cron.due(T0, T0 + timedelta(minutes=15)) == T0 + timedelta(minutes=15)
    assert cron.due(T0, T0 + timedelta(minutes=50)) == T0 + timedelta(minutes=45)
    # The window's start is exclusive
    assert cron.due(T0 + timedelta(minutes=15), T0 + timedelta(minutes=16)) is None


def test_cron_in_a_time_zone():
    cron = Cron("0 9 * * MON-FRI", NY)
    thursday_9am = datetime(2026, 1, 1, 14, tzinfo=UTC)
    friday_9am = thursday_9am + timedelta(days=1)
    assert cron.due(T0, thursday_9am) == thursday_9am
    assert cron.due(thursday_9am, friday_9am - timedelta(seconds=1)) is None
    assert cron.due(thursday_9am, friday_9am) == friday_9am
    # Over the weekend, the latest time is still Friday's
    monday_8am = datetime(2026, 1, 5, 13, tzinfo=UTC)
    assert cron.due(T0, monday_8am) == friday_9am
    # After the spring DST change 9am is 13:00 UTC
    assert cron.due(datetime(2026, 3, 9, tzinfo=UTC), datetime(2026, 3, 9, 14, tzinfo=UTC)) == datetime(
        2026, 3, 9, 13, tzinfo=UTC
    )


def test_cron_across_dst_changes():
    # 2:30 doesn't exist on 2026-03-08 in New York; it runs an hour later, at 3:30 EDT
    cron = Cron("30 2 * * *", NY)
    day = datetime(2026, 3, 8, tzinfo=UTC)
    assert cron.due(day, day + timedelta(days=1)) == datetime(2026, 3, 8, 7, 30, tzinfo=UTC)
    # 1:30 happens twice on 2026-11-01; it runs once, the first time
    cron = Cron("30 1 * * *", NY)
    day = datetime(2026, 11, 1, tzinfo=UTC)
    assert cron.due(day, day + timedelta(days=1)) == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)


def test_cron_day_fields():
    # Both restricted: either matches, as in cron. 2026-01-01 is the 1st, and 01-05 is a Monday
    cron = Cron("0 0 1 * MON")
    assert cron.due(T0 - timedelta(seconds=1), T0) == T0
    assert cron.due(T0, datetime(2026, 1, 5, 1, tzinfo=UTC)) == datetime(2026, 1, 5, tzinfo=UTC)
    # Only one restricted: it alone decides
    cron = Cron("0 0 * * 0")
    assert cron.due(T0, datetime(2026, 1, 5, tzinfo=UTC)) == datetime(2026, 1, 4, tzinfo=UTC)
    assert Cron("0 0 * * 7").due(T0, datetime(2026, 1, 5, tzinfo=UTC)) == datetime(2026, 1, 4, tzinfo=UTC)


def test_cron_syntax():
    assert Cron("@hourly").due(T0, T0 + timedelta(minutes=90)) == T0 + timedelta(hours=1)
    assert Cron("0 0 29 FEB *").due(T0, datetime(2029, 1, 1, tzinfo=UTC)) == datetime(2028, 2, 29, tzinfo=UTC)
    cron = Cron("5/20,58 3-4 * jan-mar *")
    assert cron.minutes == [5, 25, 45, 58]
    assert cron.hours == [3, 4]
    assert cron.months == {1, 2, 3}


@pytest.mark.parametrize(
    ("expression", "error"),
    [
        ("* * * *", "needs 5 fields"),
        ("60 * * * *", "outside 0-59"),
        ("* * * * FUNDAY", "Invalid day of week"),
        ("*/0 * * * *", "Invalid minute step"),
        ("5-1 * * * *", "Invalid minute range"),
        ("0 0 30 2 *", "never runs"),
    ],
)
def test_invalid_cron(expression, error):
    with pytest.raises(ValueError, match=error):
        Cron(expression)


@pytest.mark.parametrize(
    ("schedule", "tz", "error"),
    [
        ("@daily", "Mars/Olympus_Mons", "Unknown time zone"),
        (timedelta(hours=1), "UTC", "doesn't apply to interval"),
        (T0, "UTC", "has its own time zone"),
        (None, "UTC", "only applies to a schedule"),
    ],
)
def test_invalid_schedule_settings(pools, schedule, tz, error):
    pool = taskbird.Pool("default")
    with pytest.raises(ValueError, match=error):
        pool.task(schedule=schedule, tz=tz)


def test_describe_schedule(pools):
    pool = taskbird.Pool("default")

    @pool.task(schedule="0 9 * * MON-FRI", tz="America/New_York")
    def standup(): ...

    @pool.task(schedule=timedelta(hours=1), run_after=standup)
    def ping(): ...

    assert describe_schedule(pool.get_task("standup")) == ["0 9 * * MON-FRI (America/New_York)"]
    assert describe_schedule(pool.get_task("ping")) == ["every 1h", "after default.standup"]


def test_tick_queues_due_runs(pools, backend):
    pool = taskbird.Pool("default")

    @pool.task(schedule=timedelta(minutes=1))
    def job(): ...

    @pool.task(schedule="* * * * *")
    def cron_job(): ...

    @pool.task()
    def unscheduled(): ...

    runs = Scheduler(backend, pools, last_tick=T0).tick(T0 + timedelta(minutes=1))
    assert [run.task for run in runs] == ["job", "cron_job"]
    assert backend.run_store.get(runs[0].run_id) == runs[0]
