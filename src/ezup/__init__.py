"""Python Orchestration.

```python
import ezup

pool = ezup.Pool('default')

@pool.task(run_every=timedelta(minutes=5))
def check_the_weather():
    if raining():
        print("Still raining")
    else:
        # SDK provides hooks for common functionality like notifications, and secrets
        ezup.notify.send_email("It's not raining anymore!", "admin@acme.co")
```
"""

from ._runs import Status, TaskRun

__all__ = ["POOLS", "Pool", "Status", "Task", "TaskRun"]


class Task:
    """A task definition."""

    def __init__(self, func, run_every=None, run_after=None, run_once=None):
        self.func = func
        self.name = func.__name__
        self.run_every = run_every
        self.run_after = run_after
        self.run_once = run_once


POOLS = []
"""Global list of pools."""


class Pool:
    """A pool of workers."""

    pool_name: str
    tasks: list[Task]

    def __init__(self, pool_name: str):
        if any(pool.pool_name == pool_name for pool in POOLS):
            raise ValueError(f"Pool {pool_name!r} is already defined.")
        self.pool_name = pool_name
        self.tasks = []
        POOLS.append(self)

    def task(self, run_every=None, run_after=None, run_once=None):
        """A decorator to define a task."""

        def decorator(func):
            # Queue messages reference tasks by name, so names must be unique per pool
            if any(task.name == func.__name__ for task in self.tasks):
                raise ValueError(
                    f"Task {func.__name__!r} is already defined in pool {self.pool_name!r}."
                )
            self.tasks.append(
                Task(func, run_every=run_every, run_after=run_after, run_once=run_once)
            )
            return func

        return decorator

    def get_task(self, name: str) -> Task:
        """Look up a task by name."""
        for task in self.tasks:
            if task.name == name:
                return task
        raise KeyError(f"No task {name!r} in pool {self.pool_name!r}.")
