"""Task run records.

A TaskRun is both the queue message and the run history record, so every
backend has to serialize it - even the local one.
"""

import json
import uuid
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum


class Status(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    # A scheduled run that never ran, because an earlier run of its task hadn't finished (overlap="skip")
    SKIPPED = "skipped"


TERMINAL = frozenset({Status.SUCCEEDED, Status.FAILED, Status.CANCELLED, Status.SKIPPED})
"""Statuses a run never leaves, so their records can be cached."""


def utcnow() -> datetime:
    return datetime.now(UTC)


def run_id_floor(t: datetime) -> str:
    """A string that sorts before the id of every run created at or after `t`.

    uuid7 ids start with a 48-bit millisecond timestamp, so listing ids that
    sort after this finds the runs created since `t`.
    """
    stamp = f"{int(t.timestamp() * 1000):012x}"
    return f"{stamp[:8]}-{stamp[8:]}"


def run_id_time(run_id: str) -> datetime:
    """When the run with this (uuid7) id was created, to the millisecond."""
    return datetime.fromtimestamp(int(run_id.replace("-", "")[:12], 16) / 1000, UTC)


@dataclass(frozen=True)
class TaskRun:
    """One run of a task."""

    run_id: str
    pool: str
    task: str
    status: Status
    scheduled_for: datetime
    queued_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error: str | None = None
    triggered_by: str | None = None  # the run that queued this one, by run_after or enqueue()
    # Keyword arguments for the task function, as JSON values. Records from
    # before inputs existed have none, so they default to empty.
    inputs: dict = field(default_factory=dict)
    # Estimated compute cost in USD: run time at the worker's hourly price.
    # None where there's no price, e.g. locally.
    cost: float | None = None
    # Retries: which try this is, counting from 1, the failed run it retries,
    # and the first attempt's id, which every attempt shares (None on the first)
    attempt: int = 1
    retry_of: str | None = None
    first_attempt: str | None = None
    # Whether what follows the run's end has happened: queueing its run_after
    # tasks, or its retry or failure handler. See Worker.settle
    settled: bool = False
    # Queued by its task's schedule (or a retry of a run that was), so its task's `overlap` applies
    scheduled: bool = False
    # For a skipped run: the unfinished run of its task that it would have overlapped
    blocked_by: str | None = None

    @property
    def over(self) -> bool:
        """Whether nothing more will happen for this run: it's finished, and settled."""
        return self.status in TERMINAL and self.settled

    @classmethod
    def new(
        cls,
        pool: str,
        task: str,
        scheduled_for: datetime,
        triggered_by: str | None = None,
        inputs: dict | None = None,
        scheduled: bool = False,
    ) -> TaskRun:
        """A freshly queued run. uuid7 ids sort by creation time."""
        return cls(
            run_id=str(uuid.uuid7()),
            pool=pool,
            task=task,
            status=Status.QUEUED,
            scheduled_for=scheduled_for,
            queued_at=utcnow(),
            triggered_by=triggered_by,
            inputs=inputs or {},
            scheduled=scheduled,
        )

    def retry(self) -> TaskRun:
        """The next attempt at this failed run: a new queued run with the same inputs, linked back to it.

        It keeps `scheduled_for` and `triggered_by`, so it reads as the same
        scheduled or triggered run, tried again.
        """
        return replace(
            TaskRun.new(self.pool, self.task, self.scheduled_for, self.triggered_by, self.inputs, self.scheduled),
            attempt=self.attempt + 1,
            retry_of=self.run_id,
            first_attempt=self.first_attempt or self.run_id,
        )

    def started(self) -> TaskRun:
        return replace(self, status=Status.RUNNING, started_at=utcnow())

    def succeeded(self) -> TaskRun:
        return replace(self, status=Status.SUCCEEDED, finished_at=utcnow())

    def failed(self, error: str) -> TaskRun:
        return replace(self, status=Status.FAILED, finished_at=utcnow(), error=error)

    def cancelled(self) -> TaskRun:
        # Nothing follows a cancelled run, so it's settled already
        return replace(self, status=Status.CANCELLED, finished_at=utcnow(), settled=True)

    def skipped(self, blocked_by: str) -> TaskRun:
        """This new run, recorded as skipped instead of queued, because run `blocked_by` hadn't finished."""
        return replace(self, status=Status.SKIPPED, finished_at=self.queued_at, settled=True, blocked_by=blocked_by)

    @property
    def order(self) -> str:
        """Where this run comes among its task's runs: its first attempt's id, so a retry keeps its run's place."""
        return self.first_attempt or self.run_id

    def priced(self, hourly: float) -> TaskRun:
        """This finished run, with its cost at `hourly` USD per hour of run time."""
        if self.started_at is None:
            return self
        hours = (self.finished_at - self.started_at).total_seconds() / 3600
        return replace(self, cost=hours * hourly)

    def to_json(self) -> str:
        data = asdict(self)
        for key, value in data.items():
            if isinstance(value, datetime):
                data[key] = value.isoformat()
        return json.dumps(data)

    @classmethod
    def from_json(cls, raw: str) -> TaskRun:
        data = json.loads(raw)
        data["status"] = Status(data["status"])
        for key in ("scheduled_for", "queued_at", "started_at", "finished_at"):
            if data[key] is not None:
                data[key] = datetime.fromisoformat(data[key])
        return cls(**data)


@dataclass(frozen=True)
class Heartbeat:
    """A worker's note that it's running a run, rewritten every few seconds while it does.

    An index of what's running, for the watchdog: the run's record stays the
    source of truth, so a stale or missing heartbeat is corrected by reading it.
    """

    run_id: str
    pool: str
    # Which worker: backend specific, e.g. a process id, or an ECS task ARN
    worker: str
    beat_at: datetime
    # When the run times out, if it does
    deadline: datetime | None = None

    def to_json(self) -> str:
        data = asdict(self)
        for key in ("beat_at", "deadline"):
            if data[key] is not None:
                data[key] = data[key].isoformat()
        return json.dumps(data)

    @classmethod
    def from_json(cls, raw: str) -> Heartbeat:
        data = json.loads(raw)
        for key in ("beat_at", "deadline"):
            if data[key] is not None:
                data[key] = datetime.fromisoformat(data[key])
        return cls(**data)
