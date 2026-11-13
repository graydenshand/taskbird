# Retries

**Priority:** must-have for the first release

## Problem

A task that raises an exception fails once and stays failed (`Worker.poll` in `src/taskbird/_worker.py`). Transient
errors such as a flaky API, a database restart or a rate limit need a person to notice and re-run the task by hand.

The only retry today happens by accident: on AWS, if a worker *crashes* mid-run, SQS redelivers the message, up to
`MAX_RECEIVES = 3` times (`src/taskbird/_backend/aws.py:81`), before it moves to the dead letter queue. So a task
that crashes the process is retried, and one that raises an exception isn't. That's backwards from what users expect,
and it reuses the same run record each time (see 03).

## Proposal

Options on `Pool.task()`:

```python
@pool.task(schedule="@hourly", retries=3, retry_delay=timedelta(minutes=1))
def sync_crm(): ...
```

- `retries`: how many more times to try after a failure (default 0).
- `retry_delay`: wait before the next attempt. A `timedelta`, maybe with exponential backoff
  (`retry_backoff=2.0`) and a cap.
- Maybe `retry_on=(SomeError,)` to retry only some exceptions. Could wait for a later release.

Each attempt is a new `TaskRun`, linked to the one before it (e.g. `retry_of=<run_id>`, `attempt=2`), so the run
history shows every attempt with its own log, and the UI can group them. The worker queues the next attempt after
the failed record is written, like it queues `run_after` runs, and before it acks the message.

Delays: SQS supports `DelaySeconds` up to 15 minutes per message. Longer delays would need the scheduler to hold the
retry. Capping `retry_delay` at 15 minutes for the first release is reasonable. The local `DirQueue` needs a
"not before" time on pending runs.

## Things to decide

- Whether retries keep the original inputs (they should).
- Whether `run_after` downstream tasks fire only on the final success (they should, and only once).
- Pool-level default for `retries`.
- The failure handler (`failure_handler=`, called in `Worker.handle_failure`) is called only when the last attempt
  fails, not for each attempt.

## Done when

- `retries` and `retry_delay` work locally and on AWS, with tests for: success on the second attempt, giving up after
  N, inputs kept, and downstream runs queued once.
- The UI shows attempts as related runs.
- README documents retries.
