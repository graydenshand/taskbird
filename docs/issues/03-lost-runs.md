# Runs stuck as "running" after a worker dies

**Priority:** must-have for the first release

## Problem

When a worker process dies mid-run (OOM kill, Fargate host failure, `kill -9`, a segfault in a C extension), the run
record stays `RUNNING` forever:

- **AWS:** the heartbeat stops, the SQS message becomes visible again after `VISIBILITY_TIMEOUT` (60s), and another
  worker picks it up and runs it again under the *same* run id, overwriting `started_at` and the log. After
  `MAX_RECEIVES = 3` receives the message goes to the `-dlq` queue, and nothing ever updates the record. The UI shows
  it running indefinitely.
- **Local:** the run's file stays in `claimed/` under the queue directory (`DirQueue` in
  `src/taskbird/_backend/local.py`) and is never redelivered or marked failed.

This is exactly when a user most needs a clear answer ("your task ran out of memory"), and it's the case where they
get the least information. An OOM-killed task is also likely to be re-run twice more, wasting money.

## Proposal

1. **A terminal status for runs whose worker vanished**, e.g. `Status.LOST` (or `FAILED` with an error like
   "worker stopped while running this task; it may have run out of memory"). Add it to `TERMINAL` in
   `src/taskbird/_runs.py`, and to the UI.

2. **Detection.**
   - AWS: the scheduler Lambda already runs every minute. It can drain each pool's DLQ, mark each run lost, and
     delete the message. Optionally also look at the ECS stopped-task reason (`OutOfMemoryError: Container killed
     due to memory usage`) and put it in the error, which would be very useful.
   - Also catch redelivery: when a worker receives a message with `ApproximateReceiveCount > 1`, note in the run's
     log that the previous attempt's worker died, instead of silently overwriting it.
   - Local: on startup, and periodically, a worker can move files in `claimed/` back to `pending/`, or mark them
     lost, if no live process holds them. Recording the claiming worker's PID in the claimed file is enough.

3. **Decide whether a crash should be retried at all.** Retries (`retries=` on `Pool` and `Pool.task()`) only cover
   runs that raise; a crash still gets SQS's fixed `MAX_RECEIVES = 3` redeliveries of the same run, on top of them.
   A lost run could count as a failed attempt instead and follow the task's `retries` setting: queue `run.retry()`
   as `Worker.retry` does, else call the failure handler. Setting `maxReceiveCount` to 1 and making retries explicit
   might be simplest.

4. **Call the failure handler for lost runs.** `failure_handler=` (on `Pool` and `Pool.task()`) is called by
   `Worker.handle_failure` in `src/taskbird/_worker.py` when a run raises, but a lost run has no worker left to call
   it. The scheduler Lambda can't call it directly either: it imports user code, but it can't read the project's
   environment variables, so a handler that needs a secret (a webhook URL) would fail there.

   Instead, whatever marks the run lost (the scheduler draining the DLQ, or a local worker recovering `claimed/`)
   queues an internal "failure handler" run on the task's pool. A worker picks it up and calls `handle_failure` with
   the environment loaded, like it does for any other failed run. Timeouts (04) can use the same path if the worker
   is killed to enforce them. The internal run shouldn't show up as a normal task run in history, and it needs a
   guard so a handler that crashes its worker isn't retried forever.

5. **Optional: alerts when user code never loads.** If the worker image can't import the user's module, there's no
   handler to call. As a safety net that needs no user code, workers could publish a `Failed` count per pool and task
   to the existing `taskbird` CloudWatch namespace, and the README could show how to put a CloudWatch alarm on it, or
   on DLQ depth, with an SNS email subscription.

## Done when

- A worker killed mid-run leaves a run marked lost/failed within a few minutes, locally and on AWS, with a readable
  reason.
- Tests cover the DLQ drain and the local claimed-file recovery.
- README explains what happens when a worker dies.
- The failure handler is called once for a lost run, with the environment loaded, and a test covers it.
