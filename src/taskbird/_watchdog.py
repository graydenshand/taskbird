"""Finding runs that ended without their worker saying so, and stopping workers that outlive their runs.

A worker running a task writes a heartbeat every few seconds and stops
itself if its run is cancelled or times out (see Worker). The watchdog covers
what a worker can't report itself: a worker that died (out of memory, a crash,
a lost host), or one too stuck to stop. It runs in the scheduler Lambda on
AWS, and in `taskbird start` locally, and needs no user code.

Whatever ends a run here marks it failed with a compare-and-swap, so a worker
finishing at the same moment can't be overwritten, then puts the run back on
its pool's queue for a worker to settle: queue a retry, or call the failure
handler with the project's variables loaded.
"""

import signal
import sys
import traceback
from datetime import datetime, timedelta

from taskbird._backend.abc import Backend, Message, Queue, RunStore
from taskbird._runs import Heartbeat, Status, TaskRun, utcnow


def describe_duration(duration: timedelta) -> str:
    """e.g. 1h30m, 45s."""
    if duration < timedelta(seconds=1):
        return f"{duration.total_seconds():g}s"
    seconds = round(duration.total_seconds())
    hours, rest = divmod(seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    parts = [f"{n}{unit}" for n, unit in ((hours, "h"), (minutes, "m"), (seconds, "s")) if n]
    return "".join(parts) or "0s"


def timed_out_error(timeout: timedelta) -> str:
    return f"Timed out after {describe_duration(timeout)}"


def worker_stopped_error(reason: str) -> str:
    error = f"The worker running this task stopped: {reason}."
    if "OutOfMemory" in reason or "SIGKILL" in reason or "exit code 137" in reason:
        error += " It most likely ran out of memory; try giving its pool more `memory`."
    return error


def append_note(run_store: RunStore, run_id: str, note: str):
    """Add a line from taskbird to the end of a run's saved log."""
    log = run_store.get_log(run_id) or ""
    if log and not log.endswith("\n"):
        log += "\n"
    run_store.put_log(run_id, f"{log}taskbird: {note}\n")


class Watchdog:
    """Checks the runs workers say they're running, and recovers abandoned queue messages.

    `pool_names` are the pools whose queues to recover messages from. `exits`
    maps worker ids to how their process ended, when whoever started it knows
    (`taskbird start` does), for a clearer error than the backend can give.
    """

    def __init__(self, backend: Backend, pool_names: list[str]):
        self.backend = backend
        self.run_store = backend.run_store
        self.pool_names = pool_names
        self.exits: dict[str, str] = {}
        # Long enough that a healthy worker has ended its run, or seen it ended, by then
        self.grace = timedelta(seconds=3 * backend.heartbeat_interval)

    def tick(self, now: datetime | None = None) -> None:
        now = now or utcnow()
        beats = {}
        for heartbeat in self.run_store.heartbeats():
            beats[heartbeat.run_id] = heartbeat
            self._guard(self._check, heartbeat, now)
        for name in self.pool_names:
            try:
                queue = self.backend.queue(name)
                messages = queue.abandoned()
            except Exception:  # noqa: BLE001
                print(f"Couldn't check pool {name} for abandoned runs:", file=sys.stderr)
                traceback.print_exc()
                continue
            for message in messages:
                self._guard(self._recover, queue, message, beats.get(message.run.run_id), now)

    def _guard(self, check, *args):
        # One unreadable record shouldn't stop the rest being checked
        try:
            check(*args)
        except Exception:  # noqa: BLE001
            print("taskbird watchdog:", file=sys.stderr)
            traceback.print_exc()

    def _gone(self, heartbeat: Heartbeat, now: datetime) -> str | None:
        """Why the heartbeat's worker stopped, or None if it may still be running."""
        gone = self.backend.worker_gone(heartbeat, now)
        if gone is None:
            return None
        return self.exits.get(heartbeat.worker) or gone

    def _check(self, heartbeat: Heartbeat, now: datetime):
        run = self.run_store.get(heartbeat.run_id)
        gone = self._gone(heartbeat, now)
        if run is None or run.status is Status.QUEUED:
            # Written just before the worker claims the run; stale only if the worker died in between
            if gone is not None or run is None:
                self.run_store.delete_heartbeat(heartbeat.run_id)
            return
        if run.status is Status.RUNNING:
            if gone is not None:
                self.end(run, worker_stopped_error(gone))
                # On AWS a worker that's merely stuck looks the same, and still holds its scale-in protection
                self.backend.stop_worker(heartbeat.worker, f"its run {run.run_id} was marked lost")
                self.run_store.delete_heartbeat(run.run_id)
            elif heartbeat.deadline is not None and now > heartbeat.deadline + self.grace:
                # The worker should have stopped it at the deadline, so it's stuck
                self.end(run, timed_out_error(heartbeat.deadline - run.started_at))
                self.backend.stop_worker(heartbeat.worker, f"its run {run.run_id} timed out")
            return
        # The run is over: cancelled, timed out or marked lost, or finished a moment ago
        if gone is not None:
            self.run_store.delete_heartbeat(run.run_id)
        elif run.finished_at is not None and now > run.finished_at + self.grace:
            # Still running a task whose run ended, and didn't stop itself
            self.backend.stop_worker(heartbeat.worker, f"its run {run.run_id} is {run.status.value}")
            self.run_store.delete_heartbeat(run.run_id)

    def _recover(self, queue: Queue, message: Message, heartbeat: Heartbeat | None, now: datetime):
        """A message whose worker is gone, e.g. from a dead letter queue: finish whatever its run still needs."""
        run = self.run_store.get(message.run.run_id)
        if run is None:
            pass
        elif run.status is Status.QUEUED:
            # Never started: run it after all
            queue.put(run)
            print(f"Queued {run.run_id} again: its worker stopped before starting it")
        elif run.status is Status.RUNNING:
            if heartbeat is not None and self._gone(heartbeat, now) is None:
                pass  # its worker is still running it; only the message was given up on
            else:
                self.end(run, worker_stopped_error("it stopped responding"))
        elif not run.settled:
            queue.put(run)  # finished, but its worker stopped before settling it
        queue.discard(message)

    def end(self, run: TaskRun, error: str) -> TaskRun | None:
        """Fail a running run from outside its worker, and queue it to be settled. None if it had already ended."""
        ended, changed = self.run_store.update(
            run.run_id, lambda r: r.failed(error) if r.status is Status.RUNNING else None
        )
        if not changed:
            return None
        print(f"Marked {run.pool}.{run.task} {run.run_id} failed: {error}")
        append_note(self.run_store, run.run_id, error)
        self.backend.queue(run.pool).put(ended)
        return ended


def describe_exit(returncode: int) -> str:
    """How a worker process ended, from its exit status, e.g. "its process was killed by SIGKILL"."""
    if returncode < 0:
        try:
            name = signal.Signals(-returncode).name
        except ValueError:
            name = f"signal {-returncode}"
        return f"its process was killed by {name}"
    return f"its process exited with exit code {returncode}"
