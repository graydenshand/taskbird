# taskbird

Taskbird provides a simple and affordable way to run Python tasks in the cloud. You write tasks as Python functions,
run them on your machine while you work on them, and deploy them to your own AWS account with one command. It's built on
serverless services (Fargate, SQS, Lambda and S3), so you pay only for what you use, and an idle deployment costs
[about $1.50 a month](#what-it-costs).

Use cases:

- Data pipelines: scheduled or event driven task execution for data processing
- Async web: offload long running work from a web server
- Resource heavy tasks: a remote environment for tasks too large for your PC

## Requirements

- Python 3.11 or newer.
- To deploy:
  - Docker, running. `deploy` builds your project into an image, for your machine's architecture (ARM on Apple
    Silicon).
  - AWS credentials that can create the deployment's resources: a CloudFormation stack with IAM roles, ECS, ECR, Lambda,
    S3, SQS, EventBridge, CloudWatch and SSM. An administrator, in practice.
  - A default VPC in the region, or [subnets you choose](#deploying-to-aws).
  - A `uv.lock`, which the image is built from. If you use pip or Poetry instead of [uv](https://docs.astral.sh/uv/),
    run `uv lock` once, or [bring your own Dockerfile](#using-your-own-dockerfile).

Nothing else is needed to run tasks locally.

## Quickstart

This makes a project with one task, runs it locally, and then deploys it. It uses uv; the [`example/`](example)
directory is the same project, ready made.

```sh
uv init --package hello && cd hello
uv add taskbird
```

Write a task in `src/hello/tasks.py`:

```python
import taskbird

pool = taskbird.Pool("default")


@pool.task(schedule="*/5 * * * *")  # every 5 minutes
def hello():
    print("Hello from taskbird")
```

and tell taskbird where it is, in `pyproject.toml`:

```toml
[tool.taskbird]
app = "hello.tasks"
```

Run it locally:

```sh
uv run taskbird tasks                    # default.hello  */5 * * * * (UTC)
uv run taskbird start --with-scheduler   # a worker, and a scheduler that queues hello every 5 minutes
```

In another terminal, queue a run straight away, and look at it:

```sh
uv run taskbird enqueue hello
uv run taskbird ui                       # opens the run history in your browser
```

To deploy, add a target to `pyproject.toml`:

```toml
[tool.taskbird.targets.prod]
backend = "aws"
```

and deploy it, with Docker running and your AWS credentials set (e.g. `AWS_PROFILE`):

```sh
uv run taskbird --target prod deploy     # takes a few minutes the first time
uv run taskbird --target prod ui         # the deployment's runs, every 5 minutes
```

`hello` now runs every 5 minutes on AWS, whether your machine is on or not. The pool scales to zero when it's idle,
so a run can take a minute or two to start while a worker starts up. When you're done, `uv run taskbird --target prod destroy` deletes everything.

From here, [Tasks](#tasks) covers schedules, and [Deploying to AWS](#deploying-to-aws) sizes pools and gives them
access to your other AWS resources.

## How it works

### Pools

A taskbird `Pool` is an autoscaling worker group that consumes tasks from a queue. You can select the minimum and
maximum number of workers, and the CPU/Memory each worker uses.

```python
import taskbird

pool = taskbird.Pool("default")
big = taskbird.Pool("big", cpu=16, memory=64, min_workers=0, max_workers=10)
```

By default a pool has workers with 0.25 vCPU and 0.5 GB of memory, and scales between 0 and 1 of them.

### Tasks

Tasks are python functions that run on a Pool.

```python
from datetime import datetime, timedelta

import taskbird

pool = taskbird.Pool("default")


# Run on a cron schedule: weekdays at 9am New York time
@pool.task(schedule="0 9 * * MON-FRI", tz="America/New_York")
def standup_reminder():
    print("Standup in 15 minutes")


# Run on an interval
@pool.task(schedule=timedelta(hours=1))
def ping():
    print("ping")


# Run after another task
@pool.task(run_after=ping)
def pong():
    print("pong")


# Run once at a specific time
@pool.task(schedule=datetime(2028, 1, 1, 0, 0), tz="Europe/London")
def happy_new_year():
    print("Happy new year!")


# Manual triggers only, can take inputs
@pool.task()
def manual_only(file: str):
    with open(file, "r") as f:
        print(f.read())
```

`schedule` takes one of:

- A cron expression: five fields (minute, hour, day of month, month, day of week), with names like `MON` and `JAN`,
  or a shortcut like `@daily` or `@hourly`. Times are in `tz`, an IANA time zone name, and UTC if it isn't given.
  Around daylight saving changes, a skipped time runs an hour later and a repeated time runs once.
- A `timedelta`: runs on an interval. Slots are counted from the Unix epoch, so `timedelta(hours=1)` runs on the hour.
- A `datetime`: runs once. A naive datetime is in `tz`, or UTC.

If the scheduler misses several times, for example while it isn't running, only the latest one runs.

### How many runs at once

A task with a `schedule` or `run_after` runs one run at a time. If a scheduled run comes
due while the task's previous run is still queued, running, or waiting to be
[retried](#retries), it's skipped: it isn't queued, and nothing is added to the run
history (the scheduler's output says it skipped it). So an hourly task that takes 90
minutes runs every other hour, never twice at once, and a backlog doesn't build up while
a pool is busy or scaling up from zero.

Two settings change this:

```python
# Up to 3 at once; scheduled runs past that are skipped
@pool.task(schedule="*/5 * * * *", max_active=3)
def poll_inbox(): ...


# Every hour gets a run, one at a time, even if they fall behind
@pool.task(schedule="@hourly", on_max_active="queue")
def append_events(): ...


# Fanned out with taskbird.enqueue(), but no more than 4 at once, to go easy on the API
@pool.task(max_active=4)
def transcribe(video_id: str): ...
```

- `max_active`: how many runs of the task may run at once, however they were queued. A
  run past the limit waits in the queue until one finishes. 1 by default for tasks with a
  `schedule` or `run_after`, and `None` (no limit, beyond the pool's `max_workers`) for
  tasks you only queue yourself. `None` lets scheduled runs overlap.
- `on_max_active`: what a scheduled run does when it comes due while the task already
  has `max_active` runs queued, running or waiting to be retried. `"skip"` (the default)
  doesn't queue it. `"queue"` queues it to wait its turn, so every scheduled time gets a run.

Runs queued by hand, by `taskbird.enqueue()` or by `run_after` are never skipped: past
the limit, they wait their turn. They count towards it too, so a run you queue yourself
can cause the next scheduled run to be skipped.

A run that's waiting to start counts towards the limit as well, so a run of a task whose
pool can't start workers (for example, one that's misconfigured) holds up the task until
it's [cancelled](#timeouts-and-cancelling). A run whose worker dies is marked failed
within a few minutes (see [When a worker dies](#when-a-worker-dies)), so it doesn't hold
up the task for long. Waiting runs are tried again every 2 seconds locally and every 20
seconds on AWS, roughly in the order they were queued (SQS doesn't guarantee it).

### Running locally

You can run workers locally, with or without a scheduler.

```sh
taskbird start [--with-scheduler]
```

Each pool's worker runs in its own process, and is restarted if it exits. Ctrl+C
stops them, and marks any runs they were in the middle of as failed.

### Deployment

To deploy the project, add a target definition to the project's pyproject.toml file
and run the deploy command.

```toml
[tool.taskbird.targets.prod]
backend = "aws"
```

```sh
taskbird --target prod deploy
```

You can also configure environment variables for the workers.

```sh
taskbird --target prod env set DATABASE_URL
taskbird --target prod env set --plain ENVIRONMENT prod
```

See [Targets](#targets) and [Deploying to AWS](#deploying-to-aws) for the details.

### UI

Use the built in user interface to view run history and manage the project.

```sh
taskbird ui
```

It serves a page on localhost that lists recent runs, shows their logs, errors and attachments, queues and cancels
runs, sets environment variables, and switches between targets. Nothing extra is deployed for it: for a deployment,
it uses your own AWS credentials.

Under each pool, the UI shows what it's doing right now: its running workers (and any autoscaling is starting or
stopping), and its queued and in progress runs. Locally, only the queue is counted. For a deployed pool, the
"metrics" link opens its ECS service in the AWS console, which graphs its history.

The time window picks which runs to list: a preset from the last hour to the last 30 days, or "Custom…" from a date
and time up to now, or, after clicking "now", to another time. The page's URL keeps it, e.g. `?window=7d`, so a view
can be bookmarked or shared. Up to 200 runs load at first; for a busy window, "Show more" loads more, up to 1,000.

The "Find run id" box filters the list to runs whose id contains what you type. A whole id (or a pasted line
containing one, such as a [failure alert](#failure-alerts)) finds that run from any time, not just the window shown,
and opens it. `taskbird ui --run <run_id>` opens the UI on that run.

For deployed runs, the UI shows an estimated cost: the run's duration at its worker's Fargate price, based on the
pool's `cpu`, `memory` and `disk` and us-east-1 on-demand rates. The total for the runs on screen appears next to the
run counts. It leaves out time workers spend idle (e.g. with `min_workers >= 1`) and the deployment's fixed costs
(see [What it costs](#what-it-costs)). Every AWS resource is tagged `taskbird:project`, and pool services
`taskbird:pool`, so activating those tags as cost allocation tags in the Billing console gives you actual costs in
Cost Explorer.

### Enqueue runs externally

```sh
taskbird enqueue happy_new_year
taskbird enqueue ingest --input path=data/2026-11.csv  # with inputs
taskbird enqueue ingest --wait --timeout 30m           # wait for it, e.g. in CI
```

Name a task as `<pool>.<task>`, or just `<task>` if only one pool has a task by that name.

With `--wait`, `enqueue` waits for the run to finish, and for its [retries](#retries) if it fails and has any left,
then exits 0 if it succeeded and 1 if it failed, was cancelled, or is still going after `--timeout`.

On AWS, other services can queue runs too. The deployment's `EnqueueFunctionArn` stack output is a Lambda function
that queues a run when it's invoked with an event like this:

```json
{"taskbird": "enqueue", "task": "default.ingest", "inputs": {"path": "s3://bucket/2026-11.csv"}}
```

Your account's EventBridge rules can invoke it, so a rule with an input transformer can start a task when, say, a file
lands in a bucket:

```json
{"InputPathsMap": {"key": "$.detail.object.key"},
 "InputTemplate": "{\"taskbird\": \"enqueue\", \"task\": \"default.ingest\", \"inputs\": {\"path\": <key>}}"}
```

An event naming an unknown task, or with inputs that don't match it, fails the invocation without queueing anything.
EventBridge retries a failed invocation for up to a day, so give the rule's target a retry policy and a dead-letter
queue to keep a bad event from being retried that long. Anything else that can invoke a Lambda function, with
`lambda:InvokeFunction` on it, can queue runs the same way.

## When to use `run_after`

`run_after` is for a task that **consumes** another task's output, not for
splitting one job into steps. A good fit is a dataset and the report that reads
it:

```python
@pool.task(schedule=timedelta(hours=1))
def ingest_listings(): ...  # update the listings dataset


@pool.task(run_after=ingest_listings)
def listings_report(): ...  # rebuild the report from the latest dataset
```

Every successful run of the upstream task queues one run of the downstream task,
whether the upstream run was scheduled or queued by hand. Failed runs queue
nothing. The upstream task can be in another pool, but it must be defined first.

To decide, ask whether the downstream task makes sense on its own: something
you'd run manually, hand to someone else to own, or delete without touching the
upstream task. If it does, use `run_after`. If it's really "step 2 of the same
job", put it in the same function.

Avoid chaining `run_after` into a pipeline (`fetch → transcribe → summarize`).
Each step would write its output to storage just for the next step to read it
back. The job's status would be split across several run records. A failure
partway through would leave half-finished state that no task owns. One task per
unit of work keeps retries and run history simple.

The exception is when steps need very different hardware. In that case, a small
task on a cheap pool can [enqueue](#queueing-tasks-from-code) the heavy work onto a bigger pool.

## Queueing tasks from code

`taskbird.enqueue()` queues a run of a task, in any pool, and returns it. It's
for when the decision to run something is made at run time:

```python
small = taskbird.Pool("small")
gpu = taskbird.Pool("gpu", cpu=4, memory=16)


@gpu.task()
def transcribe(video_id: str): ...


@small.task(schedule=timedelta(minutes=10))
def check_for_new_videos():
    for video_id in new_videos():
        taskbird.enqueue(transcribe, video_id=video_id)
```

Inside a task, the run is queued straight away, so it runs even if the calling task fails
afterwards. It records which run queued it. Outside a worker, in a script or notebook,
`enqueue()` uses the same target as the CLI: `TASKBIRD_TARGET`, else `default_target`,
else `local`.

Runs of a task you only queue yourself, like `transcribe`, run as many at once as the pool
has workers. Give it [`max_active`](#how-many-runs-at-once) to bound that.

Prefer `run_after` when one task should always follow another: it's declared up front,
so `taskbird tasks` shows it. The advice above about pipelines applies to `enqueue()` too.

## Checking on runs from code

`enqueue()` returns the run as it was queued. To see what's happened to it since, e.g. from a web server that
offloads work to taskbird:

```python
run = taskbird.enqueue(ingest, path="data/2026-11.csv")

run = taskbird.get_run(run.run_id)  # its latest record; None if there's no such run
run = taskbird.wait(run, timeout=600)  # wait for it to finish, and return its final record
if run.status is not taskbird.Status.SUCCEEDED:
    print(run.error)
print(taskbird.get_log(run))  # what it printed, as saved so far

# Recent runs, newest first: of a task (a task function, or "<pool>.<task>"), with a status, since a
# datetime or for a timedelta back from now (a day by default; None for all history), until one (now by
# default), and at most `limit` (100 by default)
failed = taskbird.runs(ingest, status="failed", since=timedelta(days=7), limit=20)
last_week = taskbird.runs(since=timedelta(days=14), until=timedelta(days=7), limit=None)
```

`wait()` raises `TimeoutError` if the run is still going after `timeout` (seconds, or a timedelta; no limit by
default). A run that fails and is [retried](#retries) is followed to its retries, so `wait()` returns the last attempt,
whose `run_id` differs from the one you passed: its `attempt` says how many tries it took. `get_log()` and `wait()`
take a `TaskRun` or a run id.

These act on the same target as `enqueue()`: inside a task, its worker's; elsewhere, the CLI's. Waiting inside a
task holds up its worker, so waiting there on a run in the same pool can wait forever if the pool has no other
worker free.

## Task inputs

A run can pass keyword arguments to its task, so a run can be about one specific thing:
one file to ingest, one user's export, one video to transcribe.

```python
@pool.task()
def ingest(path: str, overwrite: bool = False): ...
```

```python
taskbird.enqueue(ingest, path="s3://bucket/2026-11.csv", overwrite=True)
```

```sh
taskbird enqueue ingest --input path=s3://bucket/2026-11.csv   # string values
taskbird enqueue ingest --json '{"path": "s3://bucket/2026-11.csv", "overwrite": true}'
echo '{"path": "..."}' | taskbird enqueue ingest --json -
```

In `taskbird ui`, the Run button asks for a task's inputs, and each run shows the inputs
it ran with and can be run again with them.

Inputs are checked when the run is queued, so a mistake is reported to whoever queued it:

- They must match the function's parameters.
- They must be JSON values: strings, numbers, booleans, `None`, and lists and dicts of them.
  The task gets them back as JSON would return them, so a tuple arrives as a list.
- They're limited to 16 KB in all. For larger data, pass a reference such as a path or key.

Scheduled and `run_after` runs have no inputs, so those tasks must give every parameter
a default.

Inputs are stored in plain text in the run's history, so don't put credentials in them.
Use [environment variables](#environment-variables) for those.

## Attachments

Tasks can keep files with their run, such as reports, datasets and plots, and download them from `taskbird ui`:

```python
@pool.task(schedule="@daily")
def listings_report():
    df = load_listings()
    taskbird.attach(df.to_csv(index=False).encode(), name="listings.csv")

    fig.savefig(buffer := io.BytesIO(), format="png")
    taskbird.attach(buffer, name="prices.png")

    build_pdf("report.pdf")
    taskbird.attach("report.pdf")  # named after the file
```

`attach()` takes a path, bytes, or a binary file object, and uploads it straight away. A file attached before the task
fails is kept, so you can see how far the task got. Attaching the same name again replaces the earlier file.

Names may use letters, digits, spaces and `._()-`, and can't start with `.`. Locally, attachments are stored under
`.taskbird/runs/<run_id>.files/`. On AWS they're stored in the deployment's bucket under `attachments/<run_id>/`.

A task can read a file attached to an earlier run, e.g. to build on what its last run made:

```python
@pool.task(schedule="@daily")
def listings_report():
    last = taskbird.runs(listings_report, status="succeeded", since=None, limit=1)
    previous = taskbird.read_attachment(last[0], "listings.csv") if last else None  # bytes, or None
    ...
```

They can also be downloaded from the command line:

```sh
taskbird attachments list <run_id>                   # names and sizes
taskbird attachments get <run_id> report.pdf         # saved as ./report.pdf
taskbird attachments get <run_id> report.pdf -o -    # to stdout
```

`attach()` only works in the thread that runs the task. Calling it from a thread the task started raises an error.

## Environment variables

Tasks read configuration, API keys, passwords and other credentials from
environment variables:

```python
@pool.task(schedule=timedelta(hours=1))
def sync_crm():
    client = Client(api_key=os.environ["CRM_API_KEY"])
    ...
```

Workers load them fresh before every run, so a change takes effect on the next
run without a redeploy. Libraries that read their own settings from the
environment (`DATABASE_URL`, `SENTRY_DSN`, ...) pick them up too.

Variables are secret unless set with `--plain`. A secret's value is never shown
after it's set; a plain one's is.

```sh
taskbird env set CRM_API_KEY                         # a secret: prompts for the value
taskbird env set SSH_KEY < id_ed25519                # ... or reads it from stdin
taskbird env set --plain LOG_LEVEL debug             # not a secret: the value can be an argument
taskbird env list                                    # names, plain values, update times
taskbird env delete CRM_API_KEY
taskbird --target prod env set CRM_API_KEY           # a deployment's variables
```

`taskbird ui` can also list, set and delete them.

Names are letters, digits and `_`, not starting with a digit. Names starting
with `TASKBIRD_` or `AWS_` are reserved: taskbird and the AWS SDK configure workers
with them.

Each [target](#targets) has its own variables. Locally they're stored unencrypted in
`.taskbird/env.json` (owner-only, git-ignored), like a `.env` file. On AWS
they're SSM Parameter Store parameters under `/<stack name>/`: secrets
as SecureStrings, the rest as Strings. Standard parameters are free. Workers
can read them, and the scheduler can't. They can be set before the first
deploy, and `taskbird destroy` deletes them.

## When things go wrong

What taskbird does when a run doesn't go to plan, and where to read more:

| What happens                                                    | What taskbird does                                                                                       | See                                                    |
| --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| The task raises an exception                                    | The run fails, with the traceback as its `error`. It's retried if the task has `retries`.                | [Retries](#retries)                                    |
| The task runs too long                                          | It's stopped after its `timeout` (12 hours by default) and fails.                                        | [Timeouts and cancelling](#timeouts-and-cancelling)    |
| The worker runs out of memory, crashes, or its host fails       | The run is marked failed, with the reason, within a few minutes, and retried if it has retries left.     | [When a worker dies](#when-a-worker-dies)              |
| A scheduled run comes due while the last one is still going     | It's skipped, unless the task allows more at once or asks for every run to be queued.                    | [How many runs at once](#how-many-runs-at-once)        |
| The scheduler misses several times                              | Only the latest one runs.                                                                                | [Tasks](#tasks)                                        |
| A run fails for good                                            | The task's or pool's `failure_handler` is called, so you can send an alert.                              | [Failure alerts](#failure-alerts)                      |
| You want to stop a run                                          | `taskbird cancel <run_id>`, or Cancel run in the UI. Cancelled runs aren't retried.                      | [Timeouts and cancelling](#timeouts-and-cancelling)    |

Every failed run keeps its error and its log, so `taskbird runs --status failed` and `taskbird logs <run_id>` show
what went wrong (see [Monitoring](#monitoring)).

## Retries

A run that raises an exception fails, and by default stays failed. To try
again, give the task (or its pool, for all its tasks) `retries`:

```python
from datetime import timedelta


@pool.task(schedule="@hourly", retries=3, retry_delay=timedelta(minutes=1), retry_backoff=2.0)
def sync_crm(): ...
```

- `retries`: how many more times to try after a failure. 0 by default.
- `retry_delay`: how long to wait before the first retry. 1 minute by default, and at most 15 minutes.
- `retry_backoff`: what each later wait is multiplied by. With the settings above,
  the waits are 1, 2 and 4 minutes. 1.0 (the same wait each time) by default, and
  no wait grows past 15 minutes.

```python
etl = taskbird.Pool("etl", retries=2)  # every task in the pool, unless it sets its own


@etl.task(retries=0)  # never retried
def send_invoices(): ...
```

Each attempt is a new run with the same inputs and its own log. `taskbird ui` lists
them as one run, with the latest attempt's status, so a run that succeeded on a retry
doesn't count as a failure; open it to see each attempt. On the `TaskRun`, `attempt`
counts from 1, `retry_of` is the attempt before, `retried_by` the attempt after (on a failed run that was retried),
and `first_attempt` is the id every attempt shares. Tasks with `run_after` are queued once, after the
attempt that succeeds, and a [failure handler](#failure-alerts) is called once, after the last attempt fails.

Retries use the task's settings at the time the run fails, so a deploy that
changes them applies to runs already in progress. A task that's been renamed or
removed since its run was queued isn't retried.

On AWS, a pool with `min_workers=0` can scale to zero while a retry waits; a
worker starts once the retry is due, which can take a minute or two.

Runs that [time out](#timeouts-and-cancelling), or whose [worker dies](#when-a-worker-dies), count as failed
attempts and are retried the same way. [Cancelled](#timeouts-and-cancelling) runs aren't retried.

## Timeouts and cancelling

A run that takes longer than its task's `timeout` is stopped, and fails with an
error like `Timed out after 30m`. Its log keeps the output up to then. Timeouts
are 12 hours unless the task, or its pool, sets one; `None` means no limit.

```python
etl = taskbird.Pool("etl", timeout=timedelta(hours=1))  # every task in the pool, unless it sets its own


@etl.task(timeout=timedelta(minutes=10))
def sync_crm(): ...


@etl.task(timeout=None)  # runs as long as it takes
def backfill(): ...
```

To cancel a queued or running run, use `taskbird cancel <run_id>`, or Cancel run in
`taskbird ui`. A queued run never starts. A cancelled run isn't retried and doesn't call a
[failure handler](#failure-alerts).

Python can't stop a running task's thread, so a worker stops a run by exiting, and
another worker takes its place: `taskbird start` restarts it straight away, and on
AWS, ECS starts a new worker, which takes a minute or so. Workers check their run
every 2 seconds locally and every 20 seconds on AWS, so that's how long a cancel or
timeout can take to stop a task.

## When a worker dies

If a worker dies in the middle of a run (it runs out of memory, crashes, or its
host fails), the run is marked failed with the reason, e.g.

```
The worker running this task stopped: OutOfMemoryError: Container killed due to memory usage.
It most likely ran out of memory; try giving its pool more `memory`.
```

Locally, `taskbird start` sees this as soon as the worker's process exits. On AWS, the
scheduler Lambda checks every minute for workers that have stopped sending
heartbeats, so it takes two or three minutes. The run then counts as a failed attempt:
it's [retried](#retries) if its task has retries left, and otherwise its
[failure handler](#failure-alerts) is called, on another worker in the pool. A run is
never run again by the queue itself: SQS hands each message to one worker, once.

Output a task printed in its last few seconds may be missing from the run's log
(on AWS, its last 5 seconds; it's still in the worker's CloudWatch logs).

## Failure alerts

To hear about failed runs, give a pool or a task a `failure_handler`: a
function that's called with the failed `TaskRun` (with [retries](#retries), once the last attempt fails). taskbird doesn't send alerts
itself, so the handler posts wherever you want them, e.g. a Slack webhook:

```python
import os

import requests
import taskbird


def alert_slack(run: taskbird.TaskRun):
    # Deployed workers have TASKBIRD_TARGET set to the target they run on
    target = os.environ.get("TASKBIRD_TARGET", "local")
    text = (
        f"{run.pool}.{run.task} failed: {run.error.splitlines()[-1]}\n"
        f"taskbird --target {target} runs show {run.run_id}"
    )
    requests.post(os.environ["SLACK_WEBHOOK_URL"], json={"text": text}, timeout=10)


etl = taskbird.Pool("etl", failure_handler=alert_slack)


@etl.task(schedule="@daily", failure_handler=page_oncall)  # replaces the pool's handler
def nightly_load(): ...
```

The handler gets the run's pool, task, run id, inputs, times and `error` (the
task's traceback). Its `run_id` finds the run again later, with
`taskbird runs show <run_id>`, `taskbird logs <run_id>` or `taskbird ui --run <run_id>` (see [Monitoring](#monitoring)).
It runs on a worker in the task's pool, after the run is
recorded as failed, with the target's [environment variables](#environment-variables)
set, so it can read its own secrets (`taskbird env set SLACK_WEBHOOK_URL`).
It works the same with `taskbird start`, so you can try it locally.

What the handler prints is added to the end of the run's log. If it raises, the
traceback goes there and to the worker's output; the run stays failed, and the
handler isn't called again.

It's also called for runs that [time out](#timeouts-and-cancelling), and runs whose
[worker died](#when-a-worker-dies), on another worker. It isn't called for cancelled runs,
or if your code can't be imported at all.

## Monitoring

```sh
taskbird tasks                  # list every task, as <pool>.<task>, and what triggers it
taskbird ui                     # browse run history for the local target
taskbird --target prod ui       # ... or a deployment, using your own AWS credentials
taskbird runs                   # recent runs, newest first
taskbird runs show <run_id>     # one run: status, times, inputs, attachments, error
taskbird logs <run_id>          # one run's output
taskbird logs -f <run_id>       # ... printed as it's saved, until the run finishes
taskbird attachments get <run_id> <name>  # download a file the run attached
taskbird cancel <run_id>        # cancel a queued or running run
taskbird ui --run <run_id>      # the UI, opened on one run
```

`taskbird runs` lists the last day's runs, 20 at most. Narrow it down with `--task <pool>.<task>`, `--status`
(repeatable), `--since` (a duration such as `12h` or `7d`, or a date or time such as `2026-11-01`), `--until` (the
same, for runs before then) and `--limit`.
`--json` prints them as a JSON array instead of a table, and works with `runs show` too:

```sh
taskbird --target prod runs --task etl.ingest --status failed --since 7d
taskbird runs --since 2026-11-03T09:00 --until 2026-11-03T12:00   # what ran that morning
taskbird runs --json | jq -r '.[] | select(.status == "failed") | .run_id'
```

A running task's output is saved every 5 seconds, so `logs -f` runs up to that far behind it.

See [UI](#ui) for what `taskbird ui` shows.

## Targets

A target is somewhere the project runs. `local` is built in: workers on your machine, with run history under
`.taskbird/`. Deployments are targets you name in `pyproject.toml`, such as `prod` and `dev`:

```toml
[tool.taskbird]
app = "myproject.tasks"
default_target = "prod"     # optional; otherwise `local`

[tool.taskbird.targets.prod]
backend = "aws"
account = "111122223333"    # optional: refuse to act if your credentials are for another account
region = "us-east-1"

[tool.taskbird.targets.dev]
backend = "aws"
profile = "dev"             # optional: the AWS profile to use, instead of AWS_PROFILE
schedules = false           # optional: run tasks only when queued: by hand, run_after or enqueue()
```

Every command acts on one target: `--target` (or `TASKBIRD_TARGET`), else `default_target`, else `local`.
With a single deployment, set `default_target` and skip the option.

Each target is a separate deployment with its own run history and environment variables, named
`taskbird-<project name>-<target>`, so targets can share an AWS account and region. Set `stack` on a target to
choose the name yourself; renaming a target or changing `stack` deploys a new stack and leaves the old one running
until you `destroy` it under its old name.

Settings under `[tool.taskbird.aws]` apply to every AWS target, and a target's own settings replace them key by
key. For example, a target that sets `policies` uses only its own list, not the shared one.

## Deploying to AWS

```sh
taskbird --target prod deploy                 # build + push the image, create/update the stack
taskbird --target prod destroy                # delete everything, including run history and environment variables
taskbird --target prod enqueue default.hello  # queue a run of `default.hello`, outside its schedule
```

Uses your normal AWS credentials and region (`AWS_PROFILE`, `AWS_REGION`, ...), unless the target sets `profile`
or `region`, and needs Docker. `deploy` and `destroy` say which stack, account and region they act on. Each target
becomes one CloudFormation stack: an S3 bucket for run history, an SQS queue and Fargate service per pool, and a
Lambda scheduler that EventBridge invokes every minute.

Pools set their size and scaling:

```python
pool = taskbird.Pool(
    "etl",
    cpu=1,
    memory=2,
    disk=50,
    min_workers=0,
    max_workers=10,
    idle_timeout=timedelta(minutes=10),
)
```

`disk` is the GB of local disk each worker gets for scratch files (default 20, at most 200). On Fargate it also holds
the image, so a large image leaves less room for your tasks. The first 20 GB is free; beyond that it's billed per
GB-hour, a small fraction of the CPU and memory price. For more than 200 GB, stream files to and from S3.

Each pool's workers run with their own IAM role, which can already do what taskbird needs. Grant access to your
other AWS resources in `pyproject.toml`, with managed policy ARNs, inline statements, or both. Permissions under
`[tool.taskbird.aws]` (or a target's table) apply to every pool; a pool's own table adds to them:

```toml
[tool.taskbird.aws]
policies = ["arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"]

[tool.taskbird.aws.pools.reports]
statements = [
  { Effect = "Allow", Action = "s3:PutObject", Resource = "arn:aws:s3:::acme-reports/*" },
]
```

Here every pool can read from S3, and only `reports` can write reports. Use roles for AWS access rather than storing
access keys with `taskbird env set`. All pools read the same environment variables, so don't count on pools to keep
secrets apart.

Workers run in the default VPC's public subnets (outbound only, no NAT gateway).
To use other subnets, e.g. for one target:

```toml
[tool.taskbird.targets.prod]
backend = "aws"
subnets = ["subnet-0123...", "subnet-4567..."]
assign_public_ip = false  # private subnets need a NAT gateway or VPC endpoints
```

### Using your own Dockerfile

By default, `deploy` builds the image itself: your project and its locked dependencies, installed with uv from
`uv.lock` on `python:<version>-slim` (the version in `.python-version`, else the one you're running). For anything
else, such as system packages, pip or Poetry, point `dockerfile` at your own, relative to `pyproject.toml`:

```toml
[tool.taskbird]
app = "myproject.tasks"
dockerfile = "Dockerfile"
```

The image is built from the project's directory, and both the workers and the scheduler run `python -m taskbird` in
it, so it needs taskbird and your project's dependencies installed, and your project, including `pyproject.toml`, in
its working directory. For example, with pip:

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY . .
RUN pip install --no-cache-dir .
```

## Run history retention

By default, run history is kept forever. To delete old runs from a deployment, set how many days to keep them,
for every AWS target or for one:

```toml
[tool.taskbird.aws]
retention_days = 90                # run records and their logs

[tool.taskbird.targets.prod]
backend = "aws"
attachment_retention_days = 30     # optional: attachments, if they should go sooner; defaults to `retention_days`
```

`deploy` turns these into lifecycle rules on the deployment's bucket, and S3 deletes what they expire, at no charge,
usually within a day of it expiring. A run's age counts from when its record last changed, usually when it finished.
Removing a setting and deploying again keeps that history forever again, from then on. `attachment_retention_days`
can't be more than `retention_days`, since an attachment can't be found once its run is gone. It can be set on its
own, to expire attachments (usually the bulk of the storage) and keep runs forever.

Retention only deletes run records, logs and attachments. It doesn't touch the scheduler's own state, environment
variables or images (ECR keeps the last 10). Other things expire on their own schedule, whatever the setting:
CloudWatch logs of workers and the scheduler after 30 days, dead letter queue messages after 14 days, and attachment
uploads a worker didn't finish after 7.

Retention doesn't apply locally: `local` run history stays under `.taskbird/` until you delete it.

## What it costs

A deployment costs two things: a small fixed amount for being there, and the Fargate time its workers run for.

**Idle**, with every pool at `min_workers=0` (the default), a deployment with one pool costs about **$1.50 a month**
at us-east-1 prices, before the AWS free tier, which covers some of it:

| What                                                                           | About, per month                       |
| ------------------------------------------------------------------------------ | -------------------------------------- |
| The scheduler Lambda, run by EventBridge every minute (43,200 runs, 1 GB)      | $0.30, or nothing within the free tier |
| S3 requests: the scheduler reads and writes its state, and checks for workers  | $0.45                                  |
| CloudWatch alarms that scale the pool: 2, of 3 metrics each                    | $0.60 per pool                         |
| ECR storage for the image (the last 10 are kept, sharing their layers)         | $0.10 per GB                           |
| SQS requests, CloudWatch logs, S3 storage                                      | a few cents                            |
| The EventBridge rule, and environment variables (standard SSM parameters)      | free                                   |

Each other pool adds about $0.60, for its alarms, and a pool with `min_workers` equal to `max_workers` has none. Queueing
runs on an autoscaled pool also publishes a CloudWatch metric, billed for the hours it's published in: up to $0.30 a
month per pool, if runs are queued every hour.

**Running**, a worker costs its Fargate price while it runs: for the default 0.25 vCPU and 0.5 GB, about $0.01 an
hour on ARM and $0.012 on x86, plus $0.005 an hour for its public IPv4 address. With `min_workers=0`, a worker starts
when runs are queued and stops once its pool has been idle for `idle_timeout` (5 minutes by default), so a run of a
few seconds costs a few minutes of a worker. `taskbird ui` shows each run's [estimated cost](#ui).

**`min_workers=1`** keeps a worker running all the time, so runs start straight away. For the default size, that's
about **$11 a month** on ARM (the image is built for your machine, so ARM if you deploy from Apple Silicon) or $13 on
x86, including its IPv4 address. Bigger workers cost proportionally more. Private subnets avoid the IPv4 charge, but
a NAT gateway costs more than it saves.

These are estimates from AWS's published us-east-1 prices, which change from time to time and are a little higher in
most other regions. Tag-based cost allocation (see [UI](#ui)) gives you the real numbers.

## Compared to other tools

taskbird is for a Python project that needs to run some tasks, on a schedule or on demand, without running a
server for it. Some alternatives:

- **Airflow** (or Dagster, Prefect) orchestrates pipelines of many steps, with a scheduler, web server and database
  that run all the time, whether hosted for you or not. Its own advice is to run heavy work elsewhere, e.g. on ECS,
  so you deploy that and the DAGs that call it separately. taskbird runs your functions where they're defined, with
  nothing running while they're idle, but it has no DAGs: a task can only follow another with
  [`run_after`](#when-to-use-run_after).
- **Celery** is a task queue with workers, and Celery beat for schedules. It supports many brokers, but deploying
  the broker, workers and beat, and scaling them, is up to you, and there's no UI of its own (Flower is separate).
- **RQ** is a simpler task queue with a friendly API, but it needs Redis, and like Celery, it leaves deployment and
  scaling to you.
- **Lambda and EventBridge** run a function on a schedule for almost nothing, but a run can last at most 15 minutes,
  with 10 GB of memory, and you package, deploy and monitor each function yourself. taskbird's runs can be as long
  and as big as Fargate allows, and they share one project, deploy, run history and UI.

taskbird isn't a good fit if you need:

- Runs to start within seconds on a pool scaled to zero: a worker takes a minute or two to start. `min_workers=1`
  avoids that, at a cost.
- Schedules finer than a minute: the scheduler on AWS runs once a minute.
- A cloud other than AWS.

## License

MIT. See [LICENSE](LICENSE). To work on taskbird itself, see [CONTRIBUTING.md](CONTRIBUTING.md).
