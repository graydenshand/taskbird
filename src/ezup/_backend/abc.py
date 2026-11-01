"""
How is a task executed?

- Scheduler loads task defintions from user code and enqueues task runs
- Workers read one task run off their pool's queue at a time and execute it

Scheduler and Worker are the same everywhere; a backend only supplies I/O:
a queue per pool and a run store.
"""

from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass

from ezup import Pool, TaskRun


class BackendError(Exception):
    """A backend couldn't be reached or isn't set up, e.g. nothing is deployed."""


@dataclass(frozen=True)
class Message:
    """A run claimed from a queue. `receipt` is backend specific (e.g. an SQS receipt handle)."""

    run: TaskRun
    receipt: str


class Queue(ABC):
    """A queue of task runs for one pool."""

    @abstractmethod
    def put(self, run: TaskRun) -> None:
        """Enqueue a run."""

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


class Backend(ABC):
    """The I/O a deployment target provides."""

    @abstractmethod
    def queue(self, pool_name: str) -> Queue:
        """The queue for a pool."""

    @property
    @abstractmethod
    def run_store(self) -> RunStore:
        """The run history store."""

    def wake(self, pool: Pool, queued: int) -> None:
        """Make sure `pool` will pick up `queued` runs that were just queued."""

    @contextmanager
    def running(self):
        """Held while a worker executes a run, e.g. to protect it from scale-in."""
        yield
