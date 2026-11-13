"""`taskbird start`: each pool's worker in its own process, restarted when it exits.

A task's thread can't be stopped, so a worker whose run times out or is
cancelled exits instead (see Worker), and its pool gets a fresh one. Separate
processes also mean one pool's task running out of memory or crashing doesn't
take the other pools' workers with it.

The supervisor also runs the watchdog, which it tells how each worker
exited, so a run whose worker was killed says so.
"""

import os
import signal
import subprocess
import sys
import time
import traceback
from collections.abc import Callable

from taskbird._watchdog import Watchdog, describe_exit

# A worker that exits this soon after starting twice in a row (e.g. it can't import the app) is
# restarted after a pause, so a broken app doesn't spin. Once is normal: a run that's stopped.
QUICK_EXIT = 10.0
RESTART_PAUSE = 10.0


class Supervisor:
    """Runs a worker process per pool, and the watchdog if there is one.

    `command` gives the command line for a pool's worker. Workers ignore
    Ctrl+C (they're started with SUPERVISED set); the supervisor stops them,
    so their runs are marked as stopped rather than left half done.
    """

    def __init__(self, command: Callable[[str], list[str]], pool_names: list[str], watchdog: Watchdog | None):
        self.command = command
        self.pool_names = pool_names
        self.watchdog = watchdog
        self.procs: dict[str, subprocess.Popen] = {}
        self.started: dict[str, float] = {}
        self.due: dict[str, float] = {}
        self.quick_exits: dict[str, int] = {}

    def _spawn(self, name: str):
        self.procs[name] = subprocess.Popen(self.command(name), env=os.environ | {"TASKBIRD_SUPERVISED": "1"})
        self.started[name] = time.monotonic()

    def _exited(self, name: str, returncode: int, restart: bool = True):
        proc = self.procs.pop(name)
        reason = describe_exit(returncode)
        if self.watchdog is not None:
            self.watchdog.exits[str(proc.pid)] = reason
        if not restart:
            return
        quick = time.monotonic() - self.started[name] < QUICK_EXIT
        self.quick_exits[name] = self.quick_exits.get(name, 0) + 1 if quick else 0
        pause = RESTART_PAUSE if self.quick_exits[name] > 1 else 0
        print(
            f"taskbird: worker for pool {name} stopped ({reason}); "
            + (f"starting another in {pause:.0f}s" if pause else "starting another"),
            file=sys.stderr,
        )
        self.due[name] = time.monotonic() + pause

    def check(self):
        """Restart workers that have exited, and run the watchdog once."""
        for name in self.pool_names:
            proc = self.procs.get(name)
            if proc is None:
                if time.monotonic() >= self.due.get(name, 0):
                    self._spawn(name)
            elif (returncode := proc.poll()) is not None:
                self._exited(name, returncode)
        if self.watchdog is not None:
            try:
                self.watchdog.tick()
            except Exception:  # noqa: BLE001
                traceback.print_exc()

    def run(self, interval: float = 1.0):
        # `kill` and service managers stop with SIGTERM: stop the workers then too, rather than orphan them
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
        try:
            while True:
                self.check()
                time.sleep(interval)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        """Stop every worker, and mark the runs they were in the middle of."""
        for proc in self.procs.values():
            proc.send_signal(signal.SIGTERM)
        for name, proc in list(self.procs.items()):
            try:
                returncode = proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                returncode = proc.wait()
            self._exited(name, returncode, restart=False)
        if self.watchdog is not None:
            self.watchdog.tick()
