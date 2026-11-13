# README and docs pass before release

**Priority:** must-have for publishing

The README is thorough on features but reads as notes for someone who already knows the project. A pass for a
first-time reader:

## Fixes

- `taskbird --taret prod deploy` → `--target`.
- Pools snippet: keep one of `default = taskbird.Pool("default")` / `pool = taskbird.Pool("default")`, and use the
  same name in every example (the rest of the README uses `pool`).
- Tasks snippet: remove the stray blank line at the top, and import `timedelta`, `datetime` and `taskbird`, so it runs
  if pasted.
- The internal link `[enqueue](#queueing-tasks-from-code)` and the others should be checked once the headings are
  final.

## Additions

- **Quickstart near the top:** install → `pyproject.toml` with `[tool.taskbird] app = ...` → one task →
  `taskbird start --with-scheduler` → `taskbird ui` → add a target → `taskbird deploy`. The `example/` package could
  be the quickstart.
- **Requirements up front:** Docker, AWS credentials, and a `uv.lock` (or a custom Dockerfile). `_images.py` refuses to
  build without one of them, and pip/poetry users will hit that on their first deploy.
- **What it costs when idle:** "low monthly overhead" is the main pitch, so give an estimate for an idle deployment
  with `min_workers=0` (the Lambda every minute, EventBridge, S3, SQS requests, CloudWatch logs and alarms), and what
  `min_workers=1` adds.
- **What happens when things go wrong:** failures, retries (02), worker crashes and OOM (03), timeouts (04), and
  overlapping runs (05), linked from one section once those land.
- **Comparison:** a short "why not Airflow / Celery / RQ / Lambda + EventBridge" section. `docs/spec.md` already has
  most of this.

## Housekeeping

- `docs/spec.md` is titled "PyOrk" and uses `pyork up aws`. Update it to taskbird, or keep it out of the public repo.
  It also describes features not built yet (tasks per worker, a desktop client, storage cost attribution).
  Either mark those as planned or remove them.
- Remove `docs/issues/` (this folder) or move it to GitHub issues before publishing.
- The package docstring in `src/taskbird/__init__.py` shows `taskbird.notify.send_email`, which doesn't exist (see 01).

## Done when

- Someone new can go from `pip install` to a deployed scheduled task by following the README top to bottom.
