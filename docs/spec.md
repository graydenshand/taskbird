# PyOrk

A micro orchestrator for python.

## Project Goals

Cheap and simple orchestration, less expensive and less infrastructure than a large centralized orchestrator. Avoid noisy neighbors through project level workload isolation.

No always-on infrastructure required: no database, no control plane. Users tune cost vs. latency per workload.

Accessible to a wide audience.

Deployment models built in - e.g. `pyork up aws`.

## Use cases

Data ingestion

Async task work in a web service

Analytics / reporting

## Architecture

### Storage

File / object storage

What to track:

- Task run history (status, timestamps, logs)
- Artifacts (reports, datasets, plots), attached with `taskbird.attach()`

The run record is the source of truth for a run's state (queued → running → succeeded / failed).

### Scheduler

Responsible for enqueing tasks acording to their scheduling rules.

Invoked on a regular interval like 1min or 10s.

Tasks can be scheduled with different trigger rules:

- run_once: run once at specific time
- run_schedule: run periodically (daily, weekly, monthly, etc)
- run_after: run after another task

Tasks can also be scheduled manually be external proceses.

Scheduler accumulates tasks using import-time registration functions.

### Queue

Scheduler submits tasks to a queue, Workers pull tasks off the queue and execute them. Each pool has its own queue.

### Worker pools

A single execution model: pools of identical workers pulling from a queue, one task at a time per worker.

A project defines one or more named pools; each task targets a pool (default: `default`). A pool sets:

- Worker size (cpu / memory)
- Permissions (role)
- min / max workers - `min=0` scales to zero (cheap, cold starts); `min>=1` stays warm (low latency)
- Idle timeout before scaling down
- Tasks per worker - `1` gives each run a fresh worker (isolation for heavy or sensitive jobs)

Pools grow with queue depth and scale down when idle.

### Secret Store

A secure place to store credentials and other secret material needed by workers.

### SDK

Library for client programs to interact with the platform (view run history, trigger run, get secret).

### Desktop Client

Desktop UI allows admins to monitor project pipelines.

## Deployments

The scheduler and worker images are rebuilt using updated user code on each deploy.

The deployment supports both project and task level cost attribution:

- Compute costs - run duration × worker price; idle warm time reported as pool overhead
- Storage costs (results/logs)

### AWS

S3 bucket stores files

SQS queue per pool

ECS Fargate service per pool

EventBridge triggers the Lambda scheduler

## Comparisons

### Airflow

Centralized orchestration cluster. Bigger infrastructure footprint.

There are concepts to help isolate workloads - pools and teams.

A "Best Practice" is to delegate compute to external tasks (e.g. ECS Fargate, EMR Serverless), keeping the load on airflow workers light. This leads to a situation with separate items that need to be deployed in tandem - the core pipeline logic as well as the airflow orchestration code.

### Celery

Python task queue & worker pool. Celery beat supports scheduled jobs.

Flexible backends support several deployment options (e.g. SQS, postgres, dynamodb), but deployment is not built in.

API is not as user friendly as it could be. No user interface.

### Rq

Redis based python scheduler. Easy to use interface. Tied to redis as backend, difficult to deploy.
