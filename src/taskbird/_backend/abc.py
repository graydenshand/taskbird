"""
How is a task executed?

- Scheduler loads task defintions from user code and enqueues task runs
- Workers read one task run off their pool's queue at a time and execute it

Scheduler and Worker are the same everywhere; a backend only supplies I/O:
a queue per pool and a run store.

Environment variables are separate from the Backend: they can be set before
anything is deployed, so tasks have them on their first run.
"""

import re
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import BinaryIO

from taskbird import Pool, TaskRun
from taskbird._attachments import Attachment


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


class RunStore(ABC):
    """Run history. The stored record is the source of truth for a run's state."""

    @abstractmethod
    def put(self, run: TaskRun) -> None:
        """Create or overwrite a run record."""

    @abstractmethod
    def get(self, run_id: str) -> TaskRun | None:
        """Fetch a run record."""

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
    def list_ids(self, since: datetime) -> list[str]:
        """Ids of runs created at or after `since`, oldest first.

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
