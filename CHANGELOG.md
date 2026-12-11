# Changelog

All notable changes to taskbird are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and taskbird uses [semantic versioning](https://semver.org/) (while it's 0.x, a minor version can break things).

## [Unreleased]

- `taskbird.read_attachment()`: read a file attached to a run, e.g. an earlier run of the same task.
- `taskbird.runs(since=None)` looks through all run history.
- On AWS, other services can queue runs by invoking the stack's `EnqueueFunctionArn` with an enqueue event, and the
  account's EventBridge rules may invoke it.

## [0.1.0] - Unreleased

The first release.

- Pools: autoscaling worker groups with their own CPU, memory and worker limits.
- Tasks: Python functions run on a cron schedule, on an interval, once at a time, after another task, or by hand,
  with typed inputs.
- Concurrency limits per task, with a choice to skip or catch up on scheduled runs past the limit.
- Queueing runs from code (`taskbird.enqueue()`) or from outside, and checking on them from code.
- Retries, timeouts, cancelling, and recovery of runs whose worker died.
- Attachments: files a run saves, to list and download later.
- Environment variables and secrets for tasks.
- Failure handlers, for alerts.
- Targets: run locally, or deploy to AWS (ECS on Fargate, SQS, S3) with `taskbird deploy`.
- A CLI and a web UI (`taskbird ui`) to see pools, tasks and runs.
- Run history retention.

[Unreleased]: https://github.com/graydenshand/taskbird/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/graydenshand/taskbird/releases/tag/v0.1.0
