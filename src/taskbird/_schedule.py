"""Schedules: when the scheduler queues a task on its own.

`schedule=` takes one of:

- a cron expression, e.g. "0 9 * * MON-FRI", in `tz` (UTC by default)
- a timedelta, run on an interval, with slots aligned to the epoch
- a datetime, run once; a naive one is in `tz` (UTC by default)

Every schedule answers the same question, "the latest time in (since, now]
that this should have run", so a scheduler needs no memory beyond the time of
its previous tick (e.g. a lambda invoked once a minute).
"""

import math
from abc import ABC, abstractmethod
from datetime import UTC, date, datetime, timedelta, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class Schedule(ABC):
    @abstractmethod
    def due(self, since: datetime, now: datetime) -> datetime | None:
        """The latest time in (since, now] this should have run, if any. Only the latest missed time runs."""

    @abstractmethod
    def __str__(self) -> str:
        """A short description, e.g. "every 5m"."""


def _duration(td: timedelta) -> str:
    seconds = int(td.total_seconds())
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds % size == 0 and seconds >= size:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


class Interval(Schedule):
    def __init__(self, every: timedelta):
        if every.total_seconds() < 1:
            raise ValueError(f"Schedule intervals must be at least a second, got {every!r}.")
        self.every = every

    def due(self, since, now):
        interval = self.every.total_seconds()
        slot = math.floor(now.timestamp() / interval) * interval
        if slot > since.timestamp():
            return datetime.fromtimestamp(slot, UTC)
        return None

    def __str__(self):
        return f"every {_duration(self.every)}"


class Once(Schedule):
    def __init__(self, at: datetime):
        self.at = at.astimezone(UTC)

    def due(self, since, now):
        return self.at if since < self.at <= now else None

    def __str__(self):
        return f"once at {self.at.isoformat()}"


MONTHS = {
    name: i
    for i, name in enumerate(["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)
}
WEEKDAYS = {name: i for i, name in enumerate(["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"])}
MACROS = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}
# The most days each month can have, February in a leap year
MONTH_DAYS = (31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)


def _field(text: str, lo: int, hi: int, names: dict[str, int], what: str) -> frozenset[int]:
    """The values one cron field matches, e.g. "1-5" or "*/15" or "MON,WED"."""

    def value(s: str) -> int:
        n = names.get(s.upper()) if names else None
        if n is None:
            if not s.isdigit():
                raise ValueError(f"Invalid {what} {s!r}.")
            n = int(s)
        if not lo <= n <= hi:
            raise ValueError(f"{what.capitalize()} {n} is outside {lo}-{hi}.")
        return n

    values = set()
    for part in text.split(","):
        span, slash, step_text = part.partition("/")
        step = 1
        if slash:
            if not step_text.isdigit() or int(step_text) == 0:
                raise ValueError(f"Invalid {what} step {step_text!r}.")
            step = int(step_text)
        if span == "*":
            start, end = lo, hi
        else:
            first, dash, last = span.partition("-")
            start = value(first)
            # "5/15" means every 15 from 5, as in "5-59/15"
            end = value(last) if dash else (hi if slash else start)
            if end < start:
                raise ValueError(f"Invalid {what} range {span!r}.")
        values.update(range(start, end + 1, step))
    return frozenset(values)


class Cron(Schedule):
    """A standard five field cron expression: minute, hour, day of month, month, day of week.

    As in cron, when both day fields are restricted a day matching either one runs.
    Local times that a DST change skips run an hour later, and repeated ones run once.
    """

    def __init__(self, expression: str, tz: tzinfo = UTC):
        self.expression = expression
        self.tz = tz
        fields = MACROS.get(expression.strip().lower(), expression).split()
        if len(fields) != 5:
            raise ValueError(f"Cron expression {expression!r} needs 5 fields, got {len(fields)}.")
        minute, hour, day, month, weekday = fields
        self.minutes = sorted(_field(minute, 0, 59, {}, "minute"))
        self.hours = sorted(_field(hour, 0, 23, {}, "hour"))
        self.days = _field(day, 1, 31, {}, "day of month")
        self.months = _field(month, 1, 12, MONTHS, "month")
        # Sunday is 0 or 7
        self.weekdays = frozenset(d % 7 for d in _field(weekday, 0, 7, WEEKDAYS, "day of week"))
        self.either_day = not day.startswith("*") and not weekday.startswith("*")
        if not self.either_day and not any(d <= MONTH_DAYS[m - 1] for m in self.months for d in self.days):
            raise ValueError(f"Cron expression {expression!r} never runs.")

    def _runs_on(self, day: date) -> bool:
        if day.month not in self.months:
            return False
        on_day = day.day in self.days
        on_weekday = day.isoweekday() % 7 in self.weekdays
        return on_day or on_weekday if self.either_day else on_day and on_weekday

    def due(self, since, now):
        day = now.astimezone(self.tz).date()
        first = since.astimezone(self.tz).date()
        while day >= first:
            if self._runs_on(day):
                # Around DST changes local and UTC order can differ, so check every time in the day
                times = (
                    datetime(day.year, day.month, day.day, hour, minute, tzinfo=self.tz).astimezone(UTC)
                    for hour in self.hours
                    for minute in self.minutes
                )
                latest = max((t for t in times if since < t <= now), default=None)
                if latest is not None:
                    return latest
            day -= timedelta(days=1)
        return None

    def __str__(self):
        return f"{self.expression} ({self.tz})"


def make_schedule(schedule, tz: str | None = None) -> Schedule | None:
    """A Schedule from what `@pool.task(schedule=..., tz=...)` was given."""
    zone = UTC
    if tz is not None:
        try:
            zone = ZoneInfo(tz)
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError(f"Unknown time zone {tz!r}.") from None
    if schedule is None:
        if tz is not None:
            raise ValueError("tz only applies to a schedule.")
        return None
    if isinstance(schedule, str):
        return Cron(schedule, zone)
    if isinstance(schedule, timedelta):
        if tz is not None:
            raise ValueError("tz doesn't apply to interval schedules, which are the same in every time zone.")
        return Interval(schedule)
    if isinstance(schedule, datetime):
        if schedule.tzinfo is None:
            schedule = schedule.replace(tzinfo=zone)
        elif tz is not None:
            raise ValueError("tz doesn't apply to a datetime that has its own time zone.")
        return Once(schedule)
    raise TypeError(f"schedule must be a cron expression, timedelta or datetime, got {schedule!r}.")
