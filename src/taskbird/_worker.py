import sys
import traceback

from taskbird import FailureHandler, Pool, Status, TaskRun, _env
from taskbird._backend.abc import Backend, EnvStore
from taskbird._context import RunContext, running
from taskbird._logs import capture
from taskbird._scheduler import downstream, enqueue


class Worker:
    """Pulls runs off one pool's queue and executes them, one at a time.

    `pools` is every pool in the project, so tasks can queue runs wherever
    their `run_after` tasks, or the tasks they `enqueue()`, live. With an `env` store, its variables
    are set in os.environ before each run.
    """

    def __init__(self, backend: Backend, pool: Pool, pools: list[Pool] = (), env: EnvStore | None = None):
        self.pool = pool
        self.env = env
        self.pools = list(pools) or [pool]
        self.backend = backend
        self.queue = backend.queue(pool.pool_name)
        self.run_store = backend.run_store

    def poll(self, timeout: float = 20.0):
        """Claim one run from the queue, if any, and execute it."""
        message = self.queue.get(timeout)
        if message is None:
            return
        with self.backend.running():
            run = message.run.started()
            self.run_store.put(run)
            # The log is saved before the final status, so a finished run's log is complete
            with capture(lambda text: self.run_store.put_log(run.run_id, text)) as log:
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
                    run = run.failed(error)
                else:
                    run = run.succeeded()
            if (price := self.backend.hourly_price(self.pool)) is not None:
                run = run.priced(price)
            self.run_store.put(run)
            if run.status is Status.SUCCEEDED:
                # Before the ack: if the worker dies here, the upstream run is
                # redelivered, so downstream runs are queued at least once
                self.trigger_downstream(run)
            else:
                self.handle_failure(run, log.text())
            self.queue.ack(message)

    def failure_handler(self, task_name: str) -> FailureHandler | None:
        """The handler for failed runs of a task: its own, else its pool's.

        A task that's been renamed or removed since its run was queued gets its pool's.
        """
        try:
            return self.pool.get_task(task_name).failure_handler
        except KeyError:
            return self.pool.failure_handler

    def handle_failure(self, run: TaskRun, log_text: str):
        """Call the failure handler that applies to `run`, if there is one.

        Called after the failed run is recorded, so a handler that hangs or
        crashes the worker doesn't leave it running. The project's variables
        are still set from the run. The handler's output, and its traceback if
        it raises, are added to the end of the run's log; the run stays failed either way.
        """
        handler = self.failure_handler(run.task)
        if handler is None:
            return
        # The run's log was already saved as final; this adds to it, so a viewer
        # that read the log in the meantime can miss the handler's output
        with (
            capture(lambda text: self.run_store.put_log(run.run_id, text), initial=log_text),
            running(RunContext(run.run_id, self.backend, self.pools)),
        ):
            try:
                handler(run)
            except Exception:  # noqa: BLE001
                # sys.stderr reaches both the run's log and the worker's own output
                name = getattr(handler, "__qualname__", repr(handler))
                print(f"taskbird: failure handler {name} raised an exception:", file=sys.stderr)
                traceback.print_exc()

    def trigger_downstream(self, run: TaskRun):
        """Queue a run of every task with `run_after` set to this run's task."""
        for pool, task in downstream(self.pools, self.pool.get_task(run.task)):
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
