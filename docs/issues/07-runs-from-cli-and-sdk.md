# See and wait on runs from the CLI and SDK

**Priority:** should-have

## Problem

Run history is only visible in `taskbird ui`. There's no way to:

- list recent runs or read a run's log from the terminal, or from a script or CI job;
- check a run's status after `taskbird.enqueue()` returns. The returned `TaskRun` is a frozen snapshot of the queued
  record, with nothing to refresh it.

That limits the "offload long-running work from a web server" use case in the README. The web server can queue work,
but can't tell when it's done or whether it worked.

## Proposal

`taskbird runs show <run_id>` and `taskbird logs <run_id>` (without `--follow`) were built along with failure alerts.

**CLI**

```sh
taskbird runs [--task default.ingest] [--status failed] [--since 1d] [--limit 20]
taskbird runs show <run_id>        # status, times, inputs, error, attachments
taskbird logs <run_id> [--follow]  # logs are saved every 5s while running (FLUSH_INTERVAL in _logs.py)
taskbird attachments get <run_id> <name> [-o path]
```

**SDK**

```python
run = taskbird.enqueue(ingest, path="...")
run = taskbird.get_run(run.run_id)      # latest record
run = run.wait(timeout=600)             # poll until terminal, return the final record
taskbird.runs(task=ingest, since=...)   # recent runs
run.log()                               # captured output
```

These are thin wrappers over the existing `RunStore` (`get`, `get_log`, `list_ids`, `list_attachments`,
`open_attachment`). The UI server (`src/taskbird/_ui/__init__.py`) already has listing and caching logic that could be
shared rather than duplicated.

## Things to decide

- `TaskRun` is frozen and serialized as the queue message. Methods like `wait()` that need a backend would need it to
  know its target, or should be module functions (`taskbird.wait(run)`) instead.
- Output format for `taskbird runs`: a table, plus `--json` for scripting.
- Should `taskbird enqueue` get `--wait` and exit non-zero if the run fails? That's useful in CI.

## Done when

- The CLI commands and SDK functions above work locally and on AWS, with tests and README docs.
