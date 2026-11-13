# Task timeouts and cancelling runs

**Priority:** timeouts are a must-have; cancellation is a should-have. They're grouped because both need the same
thing: a way to stop a task that's already running. Built together with 03 (lost runs); the shared design, a
watchdog plus workers that stop themselves, is in `03-lost-runs.md`.

## Problem

- There's no limit on how long a run can take. A task stuck on a network call with no timeout holds its worker, and
  its ECS scale-in protection, for up to 48 hours (`MAX_PROTECTION = 2880` minutes in `src/taskbird/_backend/aws.py`),
  billing the whole time and blocking that worker's queue.
- There's no way to cancel a run, queued or running, from the UI or CLI.

Python can't kill a thread, and locally `taskbird start` ran every pool's worker as a thread of one process. So
stopping a running task means stopping its worker process: `taskbird start` now runs each pool's worker as its own
process and restarts it when it exits.

## Design

**Timeouts**

```python
@pool.task(timeout=timedelta(minutes=30))
```

Pools set a default for their tasks, 12 hours unless given; `timeout=None` means no limit. A worker records the run's
deadline in its heartbeat and checks it on every beat. A timed-out run fails with `error = "Timed out after 30m"`,
keeps its log up to that point, and counts as a failed attempt for retries. The failure handler is called for it, as
for any failed run, by the settle message described in 03.

**Cancellation**

- `taskbird cancel <run_id>`, and a Cancel button on queued and running runs in the UI.
- A `CANCELLED` terminal status. Cancelled runs aren't retried and don't call the failure handler.
- Queued run: the record is swapped to cancelled. A worker that later claims its message sees it isn't `QUEUED` any
  more, and acks and skips it.
- Running run: the same swap; the worker sees it on its next heartbeat and stops. The watchdog stops a worker that
  doesn't.

## Done when

- `timeout=` works locally and on AWS, and a hung task is stopped and marked failed.
- Queued and running runs can be cancelled from the CLI and UI.
- Attachments, `enqueue()` and log capture still work inside the task.
