# Tasks per worker (fresh worker per run)

**Priority:** nice-to-have; could follow the first release

## Problem

`docs/spec.md` lists a pool setting that isn't implemented:

> Tasks per worker - `1` gives each run a fresh worker (isolation for heavy or sensitive jobs)

Workers run many tasks in a row in one process today, so a task that leaks memory, changes global state, fills the
disk, or leaves secrets in `os.environ` or on disk affects the next run on that worker.

## Proposal

```python
taskbird.Pool("heavy", cpu=4, memory=16, tasks_per_worker=1)
```

After N runs the worker exits cleanly: it acks its last message, removes its scale-in protection, and exits 0. ECS
starts a replacement if the queue still has work, since autoscaling keeps `desired_count` up. Locally, the worker
thread or process restarts.

Things to check:

- ECS treats a container that exits as a stopped task and starts another to reach the desired count. That adds a
  Fargate cold start per run, which should be documented as the trade-off.
- Interaction with scaling down: if the service's desired count drops while a replacement is starting, that's fine.
- If timeouts (04) introduce a child process per run, most of the isolation benefit comes for free, and this setting
  matters only for disk and the container's other state. Consider doing 04 first and revisiting whether this is still
  needed.

## Done when

- Either `tasks_per_worker` works on AWS and locally, or it's removed from `docs/spec.md` as superseded by 04.
