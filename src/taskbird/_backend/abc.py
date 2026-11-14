"""
How is a task executed?

- Scheduler loads task defintions from user code and enqueues task runs
- Workers read one task run off their pool's queue at a time and execute it

Scheduler and Worker are the same everywhere; a backend only supplies I/O:
a queue per pool and a run store.

Environment variables are separate from the Backend: they can be set before
anything is deployed, so tasks have them on their first run.

A run's record is the source of truth for its state, and every change to its
status is a compare-and-swap (`RunStore.update`), so a worker, the watchdog
and a cancel request can't overwrite each other.
"""

import os
import re
import socket
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import BinaryIO

from taskbird import Pool, TaskRun
from taskbird._attachments import Attachment
from taskbird._runs import Heartbeat


class BackendError(Exception):
    """A backend couldn't be reached or isn't set up, e.g. nothing is deployed."""


@dataclass(frozen=True)
class Message:
    """A run claimed from a queue. `receipt` is backend specific (e.g. an SQS receipt handle)."""

    run: TaskRun
    receipt: str


@dataclass(frozen=True)
class Deployment:
    """What a cloud provider reports about a project's deployment."""

    name: str  # e.g. the CloudFormation stack
    deployed: bool
    status: str | None = None  # the provider's own wording, e.g. UPDATE_COMPLETE
    in_progress: bool = False
    failed: bool = False  # the last change didn't go through
    updated_at: datetime | None = None
    image: str | None = None
    source: str | None = None  # source_fingerprint() of the deployed code


@dataclass(frozen=True)
class PoolStatus:
    """What a pool is doing right now. None for anything the backend can't tell."""

    queued: int | None = None  # waiting for a worker
    in_progress: int | None = None  # claimed by a worker
    workers: int | None = None  # running
    desired_workers: int | None = None  # what autoscaling is heading for
    metrics_url: str | None = None  # where to see its history, e.g. a cloud console


class Queue(ABC):
    """A queue of task runs for one pool."""

    @abstractmethod
    def put(self, run: TaskRun, delay: timedelta = timedelta(0)) -> None:
        """Enqueue a run, to be claimed no sooner than `delay` from now (at most 15 minutes)."""

    @abstractmethod
    def get(self, timeout: float) -> Message | None:
        """Claim the next run, waiting up to `timeout` seconds."""

    @abstractmethod
    def ack(self, message: Message) -> None:
        """Remove a claimed run from the queue once it has finished."""

    def abandoned(self) -> list[Message]:
        """Claimed runs whose worker is gone, for the watchdog to recover, e.g. a dead letter queue.

        Each is removed with `discard` once recovered.
        """
        return []

    def discard(self, message: Message) -> None:
        """Remove a message returned by `abandoned`."""


class RunStore(ABC):
    """Run history. The stored record is the source of truth for a run's state.

    Stores also keep an index of each task's open runs (those that aren't
    `over`), so the scheduler can tell whether a task has a run in progress
    without reading its history: `put` adds an unfinished run to it, before
    writing its record, and `update` removes a run once it's over.
    """

    @abstractmethod
    def put(self, run: TaskRun) -> None:
        """Create or overwrite a run record, adding it to the open runs index if it isn't over."""

    @abstractmethod
    def get(self, run_id: str) -> TaskRun | None:
        """Fetch a run record."""

    @abstractmethod
    def update(self, run_id: str, change: Callable[[TaskRun], TaskRun | None]) -> tuple[TaskRun | None, bool]:
        """Change a run's record atomically: `change` is given the stored record and returns its
        replacement, or None to leave it as it is.

        `change` is called again with the newer record if another writer got
        there first. Returns the record as it now is (None if there isn't one),
        and whether `change` replaced it. A run the change leaves over is removed
        from the open runs index.
        """

    @abstractmethod
    def open_ids(self, pool: str, task: str) -> list[str]:
        """Ids in a task's open runs index, oldest first.

        It can still list runs that are over, or whose record doesn't exist
        (a writer stopped between the two writes), so check their records:
        see `_scheduler.unfinished_runs`.
        """

    @abstractmethod
    def close(self, pool: str, task: str, run_id: str) -> None:
        """Remove a run from its task's open runs index, if it's there."""

    @abstractmethod
    def update_slots(self, pool: str, task: str, change: Callable[[list[str]], list[str] | None]) -> list[str]:
        """Change the ids of the runs holding a task's `max_active` slots atomically, like `update`.

        `change` is given the stored ids (empty if there's no record yet) and
        returns their replacement, or None to leave them; it's called again if
        another writer got there first. Returns the ids as they now are.
        """

    @abstractmethod
    def put_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Create or overwrite a running run's heartbeat."""

    @abstractmethod
    def delete_heartbeat(self, run_id: str) -> None:
        """Remove a run's heartbeat, if it has one."""

    @abstractmethod
    def heartbeats(self) -> list[Heartbeat]:
        """Every heartbeat: the runs workers say they're running."""

    @abstractmethod
    def put_log(self, run_id: str, text: str) -> None:
        """Create or overwrite a run's captured output."""

    @abstractmethod
    def get_log(self, run_id: str) -> str | None:
        """A run's captured output, if any has been saved."""

    @abstractmethod
    def put_attachment(self, run_id: str, name: str, data: BinaryIO) -> None:
        """Create or overwrite a file attached to a run, reading `data` to its end.

        `name` has been through check_attachment_name.
        """

    @abstractmethod
    def list_attachments(self, run_id: str) -> list[Attachment]:
        """A run's attached files, sorted by name."""

    @abstractmethod
    def open_attachment(self, run_id: str, name: str) -> BinaryIO | None:
        """A file attached to a run, open for reading; None if there isn't one. The caller closes it."""

    @abstractmethod
    def list_ids(self, since: datetime, until: datetime | None = None) -> list[str]:
        """Ids of runs created at or after `since` (and before `until`, if given), oldest first.

        Only ids, because listing is cheap and fetching every record isn't:
        callers fetch the ones they need, and can cache finished runs.
        """


VAR_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
"""Names that work as environment variables, and as cloud resource names (e.g. SSM parameter paths)."""

RESERVED_PREFIXES = ("TASKBIRD_", "AWS_")
"""taskbird configures workers with these, and the AWS SDK reads its credentials from them."""


def check_var_name(name: str) -> str:
    """`name`, if it's a valid environment variable name; ValueError otherwise."""
    if not isinstance(name, str) or not VAR_NAME.fullmatch(name):
        raise ValueError(f"Variable name {name!r} must be 1-128 letters, digits or '_', and not start with a digit.")
    if name.upper().startswith(RESERVED_PREFIXES):
        raise ValueError(f"Variable names starting with {' or '.join(RESERVED_PREFIXES)} are reserved.")
    return name


@dataclass(frozen=True)
class Var:
    """What can be listed about an environment variable: a secret's value never is."""

    name: str
    secret: bool
    value: str | None = None
    updated_at: datetime | None = None


class EnvStore(ABC):
    """A project's environment variables, by name, each marked secret or not.

    Workers set them in `os.environ` before each run. The CLI and UI write,
    list and delete them, and never see a secret's value.
    """

    @abstractmethod
    def values(self) -> dict[str, str]:
        """Every variable's value, secrets included: what a worker runs tasks with."""

    @abstractmethod
    def put(self, name: str, value: str, secret: bool) -> None:
        """Create or overwrite a variable."""

    @abstractmethod
    def delete(self, name: str) -> bool:
        """Delete a variable. False if there was nothing to delete."""

    @abstractmethod
    def list(self) -> list[Var]:
        """Every variable, sorted by name, with values only for those that aren't secret."""


class Backend(ABC):
    """The I/O a deployment target provides."""

    # How often a worker running a task writes its heartbeat, and checks whether its run was ended
    # from outside, e.g. cancelled, in seconds
    heartbeat_interval: float = 20.0
    # How often a running task's log is saved, in seconds. Output since the last save is lost if its worker dies
    log_interval: float = 5.0
    # How long a run of a task at its max_active waits on the queue before a worker tries it again, in seconds
    hold_interval: float = 20.0

    @abstractmethod
    def queue(self, pool_name: str) -> Queue:
        """The queue for a pool."""

    @property
    @abstractmethod
    def run_store(self) -> RunStore:
        """The run history store."""

    def pool_status(self, pools: list[Pool]) -> dict[str, PoolStatus]:
        """Each pool's current status, by name. Pools that aren't deployed are left out."""
        return {}

    def hourly_price(self, pool: Pool) -> float | None:
        """Estimated USD per hour for one of `pool`'s workers, where this process runs; None if unknown."""
        return None

    def wake(self, pool: Pool, queued: int) -> None:
        """Make sure `pool` will pick up `queued` runs that were just queued."""

    @contextmanager
    def running(self):
        """Held while a worker executes a run, e.g. to protect it from scale-in."""
        yield

    def leave_running(self) -> None:
        """Undo `running()` for a worker that's about to exit without leaving it."""

    def worker_id(self) -> str:
        """Which worker this process is, as recorded in its heartbeats."""
        return f"{socket.gethostname()}:{os.getpid()}"

    def worker_gone(self, heartbeat: Heartbeat, now: datetime) -> str | None:
        """Why the worker that wrote `heartbeat` has stopped, or None if it may still be running.

        By default, a worker is gone once it's missed a few heartbeats.
        """
        if now - heartbeat.beat_at > timedelta(seconds=6 * self.heartbeat_interval):
            return f"it stopped sending heartbeats at {heartbeat.beat_at:%H:%M:%S} UTC"
        return None

    def stop_worker(self, worker: str, reason: str) -> None:
        """Stop the worker with this id, if it's still running. Does nothing where it can't."""
