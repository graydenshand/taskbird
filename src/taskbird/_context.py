"""The run a worker thread is executing, for the functions tasks call: `attach()` and `enqueue()`.

Set per thread, like log capture, so several workers can run tasks in one
process. Threads a task starts itself have no current run.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from taskbird import Pool
    from taskbird._backend.abc import Backend

_local = threading.local()


@dataclass(frozen=True)
class RunContext:
    run_id: str
    backend: Backend
    # Every pool in the project, so a task can queue runs in any of them
    pools: list[Pool]


@contextmanager
def running(context: RunContext):
    """Within this, the current thread is executing `context.run_id`."""
    _local.context = context
    try:
        yield
    finally:
        _local.context = None


def current() -> RunContext | None:
    """The run this thread is executing, if it's a worker's."""
    return getattr(_local, "context", None)
