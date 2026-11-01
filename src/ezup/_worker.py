import traceback

from ezup import Pool
from ezup._backend.abc import Backend
from ezup._logs import capture


class Worker:
    """Pulls runs off one pool's queue and executes them, one at a time."""

    def __init__(self, backend: Backend, pool: Pool):
        self.pool = pool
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
                    # Inside the try: a task renamed or removed since the run was queued fails the run
                    self.pool.get_task(run.task).func()
                except Exception:
                    error = traceback.format_exc()
                    log.write(error)
                    run = run.failed(error)
                else:
                    run = run.succeeded()
            self.run_store.put(run)
            self.queue.ack(message)

    def loop(self):
        """Poll the queue and execute runs in a loop."""
        while True:
            self.poll()
