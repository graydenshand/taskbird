"""How tasks get their environment variables: in `os.environ`, set before each run.

Workers load the project's variables fresh for every run, so changes take
effect on the next run without a redeploy. A variable deleted since the last
run is removed again, and if it had shadowed one the process started with,
that value comes back.
"""

import os
import threading

_lock = threading.Lock()
# Each variable this module has set, and what os.environ held for it before (None if nothing)
_shadowed: dict[str, str | None] = {}


def apply(values: dict[str, str]):
    """Make `values` the project's variables in `os.environ`, undoing ones no longer set.

    `taskbird start` runs a worker per pool on threads, which share os.environ;
    they all load the same variables, so the lock only keeps the bookkeeping straight.
    """
    with _lock:
        for name in [name for name in _shadowed if name not in values]:
            original = _shadowed.pop(name)
            if original is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = original
        for name, value in values.items():
            if name not in _shadowed:
                _shadowed[name] = os.environ.get(name)
            os.environ[name] = value


def reset():
    """Undo every variable `apply` has set. For tests."""
    apply({})
