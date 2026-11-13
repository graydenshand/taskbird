# Overlapping runs of the same task

**Priority:** must-have for the first release, at least as documented behaviour

## Problem

`Scheduler.tick` (`src/taskbird/_scheduler.py`) queues a run whenever a task is due, whether or not the previous run
has finished. If an hourly task takes 90 minutes, or a backlog builds while a pool is scaled to zero:

- With `max_workers > 1`, two runs of the same task can run at once. Most ETL code isn't written for that (two jobs
  writing the same table or file).
- With `max_workers = 1`, runs pile up in the queue and run back to back, catching up on stale schedule slots.

Neither is documented, and users have no way to choose.

## Proposal

A per-task setting, with a safe default:

```python
@pool.task(schedule="@hourly", overlap="skip")
```

- `"skip"` (proposed default for scheduled runs): if a run of this task is queued or running, the scheduler doesn't
  queue another. It could record a skipped run so the history shows why nothing ran.
- `"queue"`: queue it anyway, and run it after the current one (current behaviour with one worker).
- `"allow"`: run concurrently (current behaviour with several workers).

Possibly also `max_concurrency=N` later, for tasks queued many times with different inputs (e.g. `transcribe`
queued once per video) that shouldn't overwhelm a downstream API.

## Implementation notes

- The scheduler needs to know whether a task has an unfinished run. `RunStore.list_ids(since)` plus `get` would work,
  but on AWS that's an S3 list and several gets per task per minute. A small per-task "latest run" pointer (e.g.
  `latest/<pool>/<task>` in the bucket, written when a run is queued and when it finishes) makes this one read per
  task.
- `"skip"` in the scheduler alone isn't airtight (a run queued by hand or by `run_after` can still overlap). Enforcing
  it fully would need the worker to check, and requeue or skip, when it claims a run. Deciding which runs `overlap`
  applies to (scheduled only, or all) is part of this issue.
- Retries: a retry of a scheduled run can still be waiting or running when the next scheduled run comes due (with
  `retries=3` and `retry_delay=timedelta(minutes=15)`, an hourly task waits 45 minutes between its attempts, before
  counting how long they run). `"skip"` should count a
  pending retry as an unfinished run.
- Interaction with lost runs (03): a run stuck as `RUNNING` would block a `"skip"` task forever, so 03 should land
  first or together.

## Done when

- `overlap=` works locally and on AWS, with tests.
- The default is chosen and documented in the README's schedule section.
