import os
import sys
import threading
import traceback
from dataclasses import replace
from datetime import timedelta

from taskbird import FailureHandler, Pool, Status, TaskRun, _env
from taskbird._backend.abc import Backend, EnvStore, Message
from taskbird._context import RunContext, running
from taskbird._logs import RunLog, capture
from taskbird._runs import Heartbeat, utcnow
from taskbird._scheduler import downstream, enqueue, free_slot, put_queued, take_slot
from taskbird._watchdog import timed_out_error


class Worker:
    """Pulls runs off one pool's queue and executes them, one at a time.

    `pools` is every pool in the project, so tasks can queue runs wherever
    their `run_after` tasks, or the tasks they `enqueue()`, live. With an `env` store, its variables
    are set in os.environ before each run.

    While a task runs, the worker writes a heartbeat every `backend.heartbeat_interval`
    seconds, and checks the run's record: once the run times out, or is ended
    from outside (cancelled, or marked lost by the watchdog), a worker with
    `exit_on_stop` exits, since a task's thread can't be stopped any other way, and
    whatever started it starts another (ECS, or `taskbird start`). Without
    `exit_on_stop`, as in tests, the task carries on and its result is discarded.

    A run of a task with `max_active` takes one of its slots before it starts.
    While they're all taken, it goes back on the queue for `backend.hold_interval`
    seconds each time it's claimed.
    """

    def __init__(
        self,
        backend: Backend,
        pool: Pool,
        pools: list[Pool] = (),
        env: EnvStore | None = None,
        exit_on_stop: bool = False,
    ):
        self.pool = pool
        self.env = env
        self.pools = list(pools) or [pool]
        self.backend = backend
        self.queue = backend.queue(pool.pool_name)
        self.run_store = backend.run_store
        self.exit_on_stop = exit_on_stop

    def poll(self, timeout: float = 20.0):
        """Claim one message from the queue, if any, and do what its run needs."""
        message = self.queue.get(timeout)
        if message is None:
            return
        with self.backend.running():
            run = self.run_store.get(message.run.run_id)
            if run is None:
                print(f"No record of run {message.run.run_id}; skipping it", file=sys.stderr)
            elif run.status is Status.QUEUED:
                limit = self._max_active(run)
                if limit is not None and not take_slot(self.run_store, run, limit):
                    # Raises if it can't be put back, leaving the message for the watchdog to recover
                    self.queue.put(run, timedelta(seconds=self.backend.hold_interval))
                    print(f"Run {run.run_id} of {run.pool}.{run.task} is waiting: it's at max_active={limit}")
                else:
                    try:
                        run = self.execute(message, run)
                    finally:
                        # A worker that exits mid-run leaves its slot, freed once the run is marked ended
                        if limit is not None:
                            free_slot(self.run_store, run)
                    self.settle(run)
            else:
                # A settle message, a duplicate delivery, or a cancelled run
                self.settle(run)
            self._ack(message)

    def _max_active(self, run: TaskRun) -> int | None:
        try:
            return self.pool.get_task(run.task).max_active
        except KeyError:
            return None  # fails as soon as it starts anyway

    def _ack(self, message: Message):
        try:
            self.queue.ack(message)
        except Exception:  # noqa: BLE001
            # e.g. the message went to the dead letter queue meanwhile; the record says what happened
            print(f"Couldn't remove run {message.run.run_id} from the queue:", file=sys.stderr)
            traceback.print_exc()

    def _timeout(self, run: TaskRun) -> timedelta | None:
        try:
            return self.pool.get_task(run.task).timeout
        except KeyError:
            return None  # fails as soon as it starts anyway

    def execute(self, message: Message, run: TaskRun) -> TaskRun:
        """Claim a queued run, run its task, and record how it went. Returns the run's record as it then is.

        If another worker claimed it first, or it was cancelled, it's left alone.
        """
        heartbeat = Heartbeat(run.run_id, run.pool, self.backend.worker_id(), utcnow())
        # Written before the claim, so every running run has a heartbeat for the watchdog to check
        self.run_store.put_heartbeat(heartbeat)
        run, claimed = self.run_store.update(run.run_id, lambda r: r.started() if r.status is Status.QUEUED else None)
        if not claimed:
            self.run_store.delete_heartbeat(heartbeat.run_id)
            return run
        timeout = self._timeout(run)
        heartbeat = replace(heartbeat, deadline=run.started_at + timeout if timeout else None)
        self.run_store.put_heartbeat(heartbeat)
        stop = threading.Event()
        log_holder: list[RunLog] = []
        watcher = threading.Thread(
            target=self._watch, args=(message, heartbeat, timeout, stop, log_holder), daemon=True
        )
        try:
            # The log is saved before the final status, so a finished run's log is complete
            with capture(lambda text: self.run_store.put_log(run.run_id, text), self.backend.log_interval) as log:
                log_holder.append(log)
                watcher.start()
                try:
                    # Inside the try: a task renamed or removed since the run was queued, inputs its
                    # parameters no longer match, or variables that can't be loaded, fail the run
                    # with the reason in its log
                    if self.env is not None:
                        _env.apply(self.env.values())
                    with running(RunContext(run.run_id, self.backend, self.pools)):
                        self.pool.get_task(run.task).func(**run.inputs)
                except Exception:  # noqa: BLE001
                    error = traceback.format_exc()
                    log.write(error)
                    finished = run.failed(error)
                else:
                    finished = run.succeeded()
            finished = self._priced(finished)
            # Before the run is recorded as over, so the watcher never takes this run's own end
            # for one from outside, and exits before it's settled
            stop.set()
            # Unless the run was ended meanwhile (cancelled, timed out, marked lost): then this result is discarded
            run, _ = self.run_store.update(run.run_id, lambda r: finished if r.status is Status.RUNNING else None)
        finally:
            stop.set()
            if watcher.is_alive():
                watcher.join()
            self.run_store.delete_heartbeat(heartbeat.run_id)
        return run

    def _priced(self, run: TaskRun) -> TaskRun:
        if (price := self.backend.hourly_price(self.pool)) is not None:
            return run.priced(price)
        return run

    def _watch(
        self,
        message: Message,
        heartbeat: Heartbeat,
        timeout: timedelta | None,
        stop: threading.Event,
        log_holder: list[RunLog],
    ):
        """Beat while the task runs, and stop it once its run times out or is ended from outside."""
        while not stop.wait(self.backend.heartbeat_interval):
            try:
                self.run_store.put_heartbeat(replace(heartbeat, beat_at=utcnow()))
                run = self.run_store.get(heartbeat.run_id)
                if run is None or stop.is_set():
                    continue
                if run.status is Status.RUNNING:
                    if heartbeat.deadline is None or utcnow() < heartbeat.deadline:
                        continue
                    run, changed = self.run_store.update(
                        run.run_id,
                        lambda r: (
                            self._priced(r.failed(timed_out_error(timeout))) if r.status is Status.RUNNING else None
                        ),
                    )
                    if changed:
                        # Settled by whichever worker takes it, which may be this one once it restarts
                        self.queue.put(run)
                    elif run.status is Status.RUNNING:
                        continue
                if stop.is_set():
                    continue  # the task finished meanwhile
                self._stop(message, run, log_holder[0])
                return
            except Exception:  # noqa: BLE001
                # Missing a beat or two is fine; the watchdog only gives up on a worker after several
                print("taskbird: heartbeat failed:", file=sys.stderr)
                traceback.print_exc()

    def _stop(self, message: Message, run: TaskRun, log: RunLog):
        """Stop the task of a run that's ended, by exiting the worker process."""
        why = "it was cancelled" if run.status is Status.CANCELLED else (run.error or run.status.value).strip()
        if not self.exit_on_stop:
            log.write(f"\ntaskbird: {why}. Its task carries on in this process, and its result will be discarded.\n")
            self.run_store.put_log(run.run_id, log.text())
            print(f"Run {run.run_id} ended ({why}), but its task can't be stopped here", file=sys.stderr)
            return
        log.write(f"\ntaskbird: {why}. Stopping the task.\n")
        try:
            self.run_store.put_log(run.run_id, log.text())
            self.run_store.delete_heartbeat(run.run_id)
            self._ack(message)
            self.backend.leave_running()
        finally:
            # Straight to the real stream: this thread's writes aren't captured, but be sure
            sys.__stderr__.write(f"taskbird: run {run.run_id} ended ({why}); exiting to stop its task\n")
            sys.__stderr__.flush()
            os._exit(0)

    def settle(self, run: TaskRun):
        """Do what follows a run's end, once: queue its `run_after` tasks, or retry it or call its failure handler.

        A failed run is marked settled before its handler is called, so a handler
        that crashes its worker isn't called again. `run_after` tasks are queued
        before a succeeded run is marked, so they're queued at least once.
        """
        if run.settled:
            return
        if run.status is Status.SUCCEEDED:
            self.trigger_downstream(run)
            self.run_store.update(run.run_id, lambda r: None if r.settled else replace(r, settled=True))
        elif run.status is Status.FAILED:
            # Settled, the run leaves the open runs index a moment before its retry joins it,
            # so a scheduler tick in between can queue a run on_max_active="skip" would have
            # skipped. It still waits for a slot, so it never runs past max_active
            # The next attempt's id is recorded as the run is settled, so whoever waits on the run
            # can follow it to its retry the moment it's over
            retry, delay = self.next_attempt(run)
            run, claimed = self.run_store.update(
                run.run_id,
                lambda r: (
                    replace(r, settled=True, retried_by=retry and retry.run_id)
                    if r.status is Status.FAILED and not r.settled
                    else None
                ),
            )
            if claimed and not (retry is not None and self.retry(run, retry, delay)):
                self.handle_failure(run)

    def next_attempt(self, run: TaskRun) -> tuple[TaskRun | None, timedelta | None]:
        """The next attempt at a failed run, and the wait before it, if its task has tries left.

        Settings come from the task as it's defined now; a task that's been
        renamed or removed since its run was queued isn't retried.
        """
        try:
            delay = self.pool.get_task(run.task).retries.delay_after(run.attempt)
        except KeyError:
            return None, None
        if delay is None:
            return None, None
        return run.retry(), delay

    def retry(self, run: TaskRun, retry: TaskRun, delay: timedelta) -> bool:
        """Queue `retry`, the next attempt at `run`. False if it couldn't be."""
        try:
            # Not woken: this worker picks it up if it's due now, and a delayed one is seen
            # by scaling once it's due, rather than keeping a worker waiting for it
            put_queued(self.run_store, self.queue, retry, delay)
        except Exception:  # noqa: BLE001
            # Then this is the last attempt, and the failure handler should hear about it
            print(f"Couldn't queue a retry of {run.run_id}:", file=sys.stderr)
            traceback.print_exc()
            try:
                self.run_store.update(
                    run.run_id, lambda r: replace(r, retried_by=None) if r.retried_by == retry.run_id else None
                )
            except Exception:  # noqa: BLE001
                traceback.print_exc()  # whoever waits on it sees the retry never appears
            return False
        print(f"Queued attempt {retry.attempt} of {run.pool}.{run.task} as {retry.run_id}, in {delay}")
        return True

    def failure_handler(self, task_name: str) -> FailureHandler | None:
        """The handler for failed runs of a task: its own, else its pool's.

        A task that's been renamed or removed since its run was queued gets its pool's.
        """
        try:
            return self.pool.get_task(task_name).failure_handler
        except KeyError:
            return self.pool.failure_handler

    def handle_failure(self, run: TaskRun):
        """Call the failure handler that applies to `run`, if there is one.

        Called after the failed run is recorded, so a handler that hangs or
        crashes the worker doesn't leave it running. The project's variables
        are set, as for a run. The handler's output, and its traceback if
        it raises, are added to the end of the run's log; the run stays failed either way.
        """
        handler = self.failure_handler(run.task)
        if handler is None:
            return
        # The run's log was already saved as final; this adds to it, so a viewer
        # that read the log in the meantime can miss the handler's output
        with (
            capture(
                lambda text: self.run_store.put_log(run.run_id, text),
                initial=self.run_store.get_log(run.run_id) or "",
            ),
            running(RunContext(run.run_id, self.backend, self.pools)),
        ):
            try:
                # Loaded again: the run may have ended on another worker, or before it loaded them
                if self.env is not None:
                    _env.apply(self.env.values())
                handler(run)
            except Exception:  # noqa: BLE001
                # sys.stderr reaches both the run's log and the worker's own output
                name = getattr(handler, "__qualname__", repr(handler))
                print(f"taskbird: failure handler {name} raised an exception:", file=sys.stderr)
                traceback.print_exc()

    def trigger_downstream(self, run: TaskRun):
        """Queue a run of every task with `run_after` set to this run's task."""
        try:
            upstream = self.pool.get_task(run.task)
        except KeyError:
            return  # removed since; nothing can say what ran after it
        for pool, task in downstream(self.pools, upstream):
            try:
                queued = enqueue(self.backend, pool, task.name, triggered_by=run.run_id)
            except Exception:  # noqa: BLE001
                # The upstream run still succeeded; one failed enqueue shouldn't stop the rest
                print(
                    f"Couldn't queue {task.qualified_name} after {run.run_id}:",
                    file=sys.stderr,
                )
                traceback.print_exc()
            else:
                print(f"Queued {task.qualified_name} as {queued.run_id} after {run.run_id}")

    def loop(self):
        """Poll the queue and execute runs in a loop."""
        while True:
            self.poll()
