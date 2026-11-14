"""Task run records.

A TaskRun is both the queue message and the run history record, so every
backend has to serialize it - even the local one.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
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


TERMINAL = frozenset({Status.SUCCEEDED, Status.FAILED, Status.CANCELLED})
"""Statuses a run never leaves, so their records can be cached."""


RUN_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
"""What run ids look like; checked before one reaches a file path or S3 key."""


def utcnow() -> datetime:
    return datetime.now(UTC)


_uuid7_lock = threading.Lock()
_uuid7_last_ms = 0
_uuid7_last_counter = 0


def uuid7() -> uuid.UUID:
    """A version 7 UUID (RFC 9562), as `uuid.uuid7()` makes on Python 3.14+.

    48 bits of millisecond timestamp, then a 42-bit counter and 32 random bits.
    The counter starts at a random value each millisecond and counts up within
    one, so ids sort by creation time even when made in the same millisecond.
    """
    global _uuid7_last_ms, _uuid7_last_counter
    with _uuid7_lock:
        ms = time.time_ns() // 1_000_000
        if ms > _uuid7_last_ms:
            counter = int.from_bytes(os.urandom(6), "big") >> 7  # 41 bits, so it has room to count up
        else:
            # Same millisecond, or the clock went back: keep counting from the last id
            ms = _uuid7_last_ms
            counter = _uuid7_last_counter + 1
            if counter >= 1 << 42:
                ms += 1
                counter = int.from_bytes(os.urandom(6), "big") >> 7
        _uuid7_last_ms, _uuid7_last_counter = ms, counter
    tail = int.from_bytes(os.urandom(4), "big")
    value = (
        (ms & 0xFFFF_FFFF_FFFF) << 80
        | 0x7 << 76
        | (counter >> 30) << 64
        | 0b10 << 62
        | (counter & 0x3FFF_FFFF) << 32
        | tail
    )
    return uuid.UUID(int=value)


def run_id_floor(t: datetime) -> str:
    """A string that sorts before the id of every run created at or after `t`.

    uuid7 ids start with a 48-bit millisecond timestamp, so listing ids that
    sort after this finds the runs created since `t`, and those that sort before
    it, the runs created before `t`.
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
    # The next attempt's id, set on a failed run as it's settled, if it's retried
    retried_by: str | None = None
    # Whether what follows the run's end has happened: queueing its run_after
    # tasks, or its retry or failure handler. See Worker.settle
    settled: bool = False
    # Queued by its task's schedule (or a retry of a run that was)
    scheduled: bool = False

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
            run_id=str(uuid7()),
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
