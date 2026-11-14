"""`taskbird.enqueue()`: queue a run of a task from code, such as another task."""

from __future__ import annotations

import os
from collections.abc import Callable
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING

from taskbird._context import current

if TYPE_CHECKING:
    from taskbird import Pool, Task, TaskRun
    from taskbird._backend.abc import Backend


def enqueue(task: Callable, /, **inputs) -> TaskRun:
    """Queue a run of `task`, a task function in any pool, and return it.

    `inputs` are passed to the task function as keyword arguments. They must be
    JSON values (str, int, float, bool, None, and lists and dicts of them),
    under 16 KB in all, and match the function's parameters; otherwise this
    raises `taskbird.InputError` and queues nothing.

    Inside a task, the run is queued on the worker's target and records the
    run that queued it. It's queued straight away, so it still runs if the
    calling task fails afterwards. Elsewhere, such as a script or notebook,
    it's queued on the project's target, like `taskbird enqueue`.

    ```python
    @small.task(schedule=timedelta(hours=1))
    def check_for_new_videos():
        for video_id in new_videos():
            taskbird.enqueue(transcribe, video_id=video_id)
    ```
    """
    from taskbird._scheduler import enqueue as enqueue_run

    context = current()
    pool, found = find_task_function(task, "taskbird.enqueue()")
    if context is None:
        return enqueue_run(current_backend(), pool, found.name, inputs=inputs)
    return enqueue_run(context.backend, pool, found.name, triggered_by=context.run_id, inputs=inputs)


def current_pools() -> list[Pool]:
    """Every pool in the project: the worker's inside a task, else those defined so far."""
    from taskbird import POOLS

    context = current()
    return context.pools if context is not None else POOLS


def find_task_function(func: Callable, caller: str) -> tuple[Pool, Task]:
    """The task `func` defines, and its pool; ValueError naming `caller` if it isn't a task function."""
    match = next(((pool, t) for pool in current_pools() for t in pool.tasks if t.func is func), None)
    if match is None:
        raise ValueError(f"{caller} takes a task function, got {func!r}.")
    return match


def current_backend() -> Backend:
    """Where SDK functions act: the worker's target inside a task, else the project's, like the CLI."""
    context = current()
    if context is not None:
        return context.backend
    return _project_backend(Path.cwd(), os.environ.get("TASKBIRD_TARGET"))


@cache
def _project_backend(cwd: Path, target_name: str | None) -> Backend:
    """The backend of the project at or above `cwd`, on the target the CLI would use.

    Cached, so queueing many runs from a script looks up a deployment once.
    """
    from taskbird._backend import make_backend
    from taskbird._config import find_project_root, resolve_name, resolve_target

    root = find_project_root(cwd)
    target, _ = resolve_target(root, target_name)
    return make_backend(target, root or cwd, resolve_name(root))
