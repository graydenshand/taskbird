# Task timeouts and cancelling runs

**Priority:** timeouts are a must-have; cancellation is a should-have. They're grouped because both need the same
thing: a way to stop a task that's already running.

## Problem

- There's no limit on how long a run can take. A task stuck on a network call with no timeout holds its worker, and
  its ECS scale-in protection, for up to 48 hours (`MAX_PROTECTION = 2880` minutes in `src/taskbird/_backend/aws.py`),
  billing the whole time and blocking that worker's queue.
- There's no way to cancel a run, queued or running, from the UI or CLI.

## Constraint: how tasks run today

The task function runs in the worker's own thread (`Worker.poll` in `src/taskbird/_worker.py`). Locally,
`taskbird start` runs one worker per pool as threads in one process (`src/taskbird/cli.py:101-114`). Python can't
safely kill a thread, and `signal.alarm` only works in the main thread. So a real timeout needs one of:

- **A child process per run.** The worker forks or spawns a process to run the task, and kills it on timeout or
  cancel. This is the robust option. It also isolates memory leaks between runs, and lets the worker report an OOM
  kill itself (helps with 03). Costs: some startup time per run, and run context (`attach()`, `enqueue()`, log
  capture) has to work across the process boundary. Log capture gets simpler, since the child's stdout/stderr
  (including subprocess and C-extension output, which `_logs.py` can't capture now) can just be piped.
- **Kill the whole worker on AWS.** One worker runs one task at a time, so the worker can just exit, and ECS replaces
  it. That only works on AWS, and a replacement costs a cold start.

A child process per run is probably the right foundation. It's the largest change in this list, so it's worth
designing before building.

## Proposal

**Timeouts**

```python
@pool.task(timeout=timedelta(minutes=30))
```

Plus a pool-level default, and maybe a global default (e.g. 12h) so nothing runs forever by accident. A timed-out
run fails with `error = "Timed out after 30m"`, keeps its log up to that point, and counts as a failed attempt for
retries (`Worker.retry`). The task's `failure_handler` is called for it, as for any failed run. If the timeout is enforced by
killing the worker, use the internal "failure handler" run from 03.

**Cancellation**

- `taskbird cancel <run_id>`, and a Cancel button on queued/running runs in the UI.
- Add a `CANCELLED` terminal status.
- Queued run: mark the record cancelled. The worker checks the record when it claims a message, and acks and skips
  cancelled runs. This works without changing the queues.
- Running run: the worker's heartbeat loop (on AWS it already wakes every 20s) checks the record for a cancel request
  and kills the child process.

## Things to decide

- Fork vs spawn for the child process: fork is fast and keeps imported user code, but isn't safe with threads
  (boto3 clients, the heartbeat thread) on all platforms.
- Whether `taskbird start` keeps running pools in threads, with each run in a child process.
- Grace period: send SIGTERM first so the task can clean up, then SIGKILL.

## Done when

- `timeout=` works locally and on AWS, and a hung task is stopped and marked failed.
- Queued and running runs can be cancelled from the CLI and UI.
- Attachments, `enqueue()` and log capture still work inside the task.
