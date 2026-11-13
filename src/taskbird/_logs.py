"""Capturing a run's output.

Workers for several pools can share a process (as in tests, or a worker
calling a failure handler while a run's thread carries on), so output can't
be captured by swapping sys.stdout per run. Instead
sys.stdout and sys.stderr are replaced once with tees that copy writes to
the current thread's run log, if it has one, and always pass them through,
so output still reaches the terminal or the cloud's log service.

Not captured: output from threads the task starts itself, and output that
bypasses sys.stdout, e.g. from subprocesses or C extensions.
"""

import logging
import sys
import threading
import traceback
from collections.abc import Callable
from contextlib import contextmanager

# A run's log keeps its last this-many characters
MAX_LOG_CHARS = 1_000_000
# How often a running task's log is saved, so it can be followed live
FLUSH_INTERVAL = 5.0

_local = threading.local()
_install_lock = threading.Lock()


class RunLog:
    """The output of one run, keeping only the tail if it gets long."""

    def __init__(self, limit: int = MAX_LOG_CHARS, initial: str = ""):
        self.limit = limit
        self._text = ""
        self._dropped = 0
        self._lock = threading.Lock()
        self.version = 0  # bumped on every write, so flushes can skip unchanged logs
        if initial:
            self.write(initial)

    def write(self, s: str):
        with self._lock:
            self._text += s
            if len(self._text) > self.limit:
                cut = len(self._text) - self.limit
                self._dropped += cut
                self._text = self._text[cut:]
            self.version += 1

    def text(self) -> str:
        with self._lock:
            if self._dropped:
                return f"[taskbird: {self._dropped} earlier characters dropped]\n{self._text}"
            return self._text


class _Tee:
    """Stands in for sys.stdout / sys.stderr."""

    def __init__(self, stream):
        self._stream = stream

    def write(self, s: str) -> int:
        log = getattr(_local, "log", None)
        if log is not None:
            log.write(s)
        return self._stream.write(s)

    def flush(self):
        self._stream.flush()

    def __getattr__(self, name):
        # encoding, isatty, fileno, ...
        return getattr(self._stream, name)


def _install():
    """Replace sys.stdout and sys.stderr with tees, once per process."""
    with _install_lock:
        if isinstance(sys.stdout, _Tee):
            return
        replaced = {}
        for name in ("stdout", "stderr"):
            stream = getattr(sys, name)
            tee = _Tee(stream)
            replaced[id(stream)] = tee
            setattr(sys, name, tee)
        # Handlers set up before now (e.g. logging.basicConfig at import time)
        # hold the original streams; point them at the tees instead
        handlers = [logging.getLogger().handlers]
        for logger in logging.Logger.manager.loggerDict.values():
            if isinstance(logger, logging.Logger):
                handlers.append(logger.handlers)
        for handler in (h for group in handlers for h in group):
            if isinstance(handler, logging.StreamHandler) and id(handler.stream) in replaced:
                handler.setStream(replaced[id(handler.stream)])


@contextmanager
def capture(save: Callable[[str], None], interval: float = FLUSH_INTERVAL, initial: str = ""):
    """Capture this thread's output into a RunLog, saving it as it grows.

    The log starts with `initial`, to add to one saved earlier. `save` is
    called with the whole log every `interval` seconds while it's changing,
    and once more at the end. Failing to save is reported but never fails the run.
    """
    _install()
    log = RunLog(initial=initial)
    saved = -1
    save_lock = threading.Lock()

    def flush():
        nonlocal saved
        with save_lock:
            version = log.version
            if version == saved:
                return
            try:
                save(log.text())
            except Exception:  # noqa: BLE001
                # Straight to the real stream: writing to sys.stderr would land in the log
                sys.__stderr__.write(f"taskbird: couldn't save run log\n{traceback.format_exc()}")
            else:
                saved = version

    stop = threading.Event()

    def flush_loop():
        while not stop.wait(interval):
            flush()

    flusher = threading.Thread(target=flush_loop, daemon=True)
    _local.log = log
    flusher.start()
    try:
        yield log
    finally:
        _local.log = None
        stop.set()
        flusher.join()
        flush()
