import sys
import traceback

from taskbird import Pool, Status, TaskRun, _env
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
            self.queue.ack(message)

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
