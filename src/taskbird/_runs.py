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


TERMINAL = frozenset({Status.SUCCEEDED, Status.FAILED})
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

    @classmethod
    def new(
        cls,
        pool: str,
        task: str,
        scheduled_for: datetime,
        triggered_by: str | None = None,
        inputs: dict | None = None,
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
        )

    def retry(self) -> TaskRun:
        """The next attempt at this failed run: a new queued run with the same inputs, linked back to it.

        It keeps `scheduled_for` and `triggered_by`, so it reads as the same
        scheduled or triggered run, tried again.
        """
        return replace(
            TaskRun.new(self.pool, self.task, self.scheduled_for, self.triggered_by, self.inputs),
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

    def priced(self, hourly: float) -> TaskRun:
        """This finished run, with its cost at `hourly` USD per hour of run time."""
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
