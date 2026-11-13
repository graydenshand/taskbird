# Runs stuck as "running" after a worker dies

**Priority:** must-have for the first release

Built together with timeouts and cancellation (04): both need a way to notice that a run is over while its worker
says otherwise, and to stop that worker. The shared design is below.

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

## Design

We considered running every task in a child process of the worker, which would let the worker see its task die and
kill it on a timeout. We chose a watchdog outside the worker instead: something outside has to notice a worker that
vanished entirely (a Fargate host failure), so letting it also handle timeouts and cancels gives one mechanism, and
keeps the per-run path in the worker simple. Running each task in a child process is still a possible later
improvement (memory isolation, capturing subprocess output, stopping a run without restarting the worker).

**The run record is the only source of truth.** Every change to a run's status is a compare-and-swap on its record
(`RunStore.update`: an `If-Match` conditional write on S3, a file lock locally). The watchdog marking a run lost and a
worker finishing it race on the same record, so exactly one wins. A worker also claims a run by swapping `QUEUED` to
`RUNNING`, so a run delivered twice is never run twice.

**Heartbeats.** While a worker runs a task, it writes a heartbeat (`heartbeats/<run_id>.json`: the pool, the worker's id,
when it last beat, and the run's deadline) every 20s on AWS and every 2s locally, and deletes it when the run ends.
Heartbeats are an index of what's running, not state: a stale or missing one is corrected by reading the record.

**A worker stops itself.** Each heartbeat also rereads the record. If the run is past its deadline, the worker marks it
failed ("Timed out after 30m"). If the record is no longer `RUNNING` (cancelled, timed out, or marked lost by the
watchdog), the worker adds a line to the run's log, acks its message and exits. On AWS, ECS starts a replacement
worker, which costs a cold start; locally, `taskbird start` restarts it. A worker created without `exit_on_stop` (as
in tests) can't stop its task's thread, so the task finishes and its result is discarded.

**The watchdog** runs in the scheduler Lambda every minute on AWS, and in `taskbird start` every second locally. It
needs no user code. For each heartbeat:

- record `RUNNING` and the worker is gone: mark the run failed with a readable reason. Locally a worker is gone when its
  process is (and `taskbird start` knows its exit status); on AWS, when its heartbeat is over two minutes old, and the
  reason comes from ECS's stopped-task reason, e.g. `OutOfMemoryError: Container killed due to memory usage`.
- record `RUNNING` and well past its deadline: the worker didn't stop it, so mark it timed out and stop the worker
  (`ecs:StopTask`, or `kill` locally).
- record no longer `RUNNING`, but the worker is still beating long after: stop the worker.

It also recovers **abandoned messages**: on AWS, the pool's dead letter queue; locally, files in `claimed/` whose worker
process is gone (the claiming PID is in the file name). Depending on the record, it puts a never-started run back on
the queue, marks a running one lost, or queues a settle message for a finished one.

**Settling.** What happens after a run ends (queue `run_after` tasks; retry; call the failure handler) is "settling",
and a run's record says whether it's been settled. When the worker running a task sees it end, it settles it itself.
When something else ends a run (the watchdog, a timeout), it puts the run back on its pool's queue as a settle
message, and a worker settles it there, with the project's variables loaded. Settling a failed run first swaps
`settled` to true, so the failure handler is called at most once even if settle messages are duplicated, and a
handler that crashes its worker isn't called again.

**No redelivery.** `maxReceiveCount` is 1: a message whose worker died goes straight to the dead letter queue, and a
lost run counts as one failed attempt under the task's `retries`, like an exception.

## Done when

- A worker killed mid-run leaves a run marked failed within a few minutes, locally and on AWS, with a readable
  reason.
- Tests cover the DLQ drain and the local claimed-file recovery.
- README explains what happens when a worker dies.
- The failure handler is called once for a lost run, with the environment loaded, and a test covers it.

Left for later: publishing a `Failed` metric for a CloudWatch alarm, for when user code can't be imported at all.
