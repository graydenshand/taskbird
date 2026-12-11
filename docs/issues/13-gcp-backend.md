# GCP backend

Add `backend = "gcp"`: the same Scheduler, Worker and Watchdog, on GCP services, with the same promise as AWS
(scales to zero, about a dollar or two a month idle, one `deploy` command).

## Mapping

| Role                    | AWS                                   | GCP                                                     |
| ----------------------- | ------------------------------------- | ------------------------------------------------------- |
| Run store               | S3, ETag conditional writes           | GCS, `if_generation_match` (0 = create only)            |
| Queue per pool          | SQS + DLQ                             | Pub/Sub topic + pull subscription, no dead letter topic |
| Workers per pool        | Fargate service + CloudWatch alarms   | Cloud Run **job**; each execution is one worker         |
| Scaling                 | Step scaling on queue metrics         | The scheduler tick starts executions; idle workers exit |
| Scheduler + watchdog    | Lambda, EventBridge every minute      | Cloud Run service, Cloud Scheduler every minute (OIDC)  |
| Environment variables   | SSM parameters under /<stack>/        | Secret Manager, one secret per variable                 |
| Images                  | ECR                                   | Artifact Registry                                       |
| Deploy / destroy        | CloudFormation stack                  | Idempotent API calls; resources labelled with the stack |
| Worker permissions      | IAM role per pool                     | Service account per pool                                |

Runtime goes in `_backend/gcp.py`, like `aws.py`. Two changes are shared: workers that exit when idle, and
dispatching `deploy` / `destroy` / `describe_destination` through `_backend/__init__.py` instead of importing `aws` in
`cli.py`.

## Decisions

**Workers are Cloud Run job executions, not worker pools.** Worker pools look like the obvious fit, but they and
their manual scaling are still in Preview, there's no autoscaling on a queue, and lowering the instance count stops
any instance, busy or not (Fargate has scale-in protection; Cloud Run doesn't). With jobs:

- A pool is a job with one task, no retries, and a 7 day timeout (the longest). Each execution runs
  `taskbird worker --pool <name> --exit-when-idle <idle_timeout>`.
- **Scaling out**: each scheduler tick counts the pool's open runs (queued + running, from the run store's open
  runs index, which is exact and has no metric lag) and its running executions, and starts
  `min(open, max_workers) - running` more, but at least `min_workers` in total. `wake()` starts one straight away if
  none are running, like it updates the ECS service on AWS.
- **Scaling in**: a worker that's been idle for `idle_timeout` exits by itself, unless that would leave fewer than
  `min_workers` running. No worker is stopped while it's running a task, so we don't need scale-in protection.
- `worker_id()` is the execution name; `worker_gone()` asks for the execution's state and why it failed (e.g. out of
  memory); `stop_worker()` cancels the execution. That matches what the AWS watchdog can do.
- A `min_workers` worker hits the 7 day limit and gets replaced on the next tick. Fine.

Idle-exit lives in the shared `Worker`, so `taskbird start` can use it too and no other backend needs it.

**No dead letter queue.** On AWS the DLQ exists because SQS would otherwise run a message again after its worker
dies. Here we let Pub/Sub redeliver it after its ack deadline: the worker's existing checks already handle it (a
QUEUED run gets claimed, a RUNNING one gets settled and acked, never run twice), and stale heartbeats still find
runs whose worker died. `Queue.abandoned()` stays at its default (empty). Pub/Sub's dead letter policy needs at
least 5 attempts anyway, so it wouldn't fit `MAX_RECEIVES = 1`.

- Leases: ack deadline 60s, extended every 20s while a run executes, like SQS visibility.
- Delays: Pub/Sub has no per-message delay. `put(run, delay)` sets a `not_before` attribute; a worker that
  receives it early sets the ack deadline to the time remaining (at most 600s per extension) and moves on. That
  covers `hold_interval` and retry delays (up to 15 minutes, so 2 bounces).

**Deploy without an IaC engine.** Deployment Manager is deprecated, and Infrastructure Manager would mean
generating Terraform. There are only about a dozen resource kinds, so `deploy` creates or updates each one, and
then deletes any stack-labelled pool resources the app no longer defines (CloudFormation does that part for us on
AWS). Nothing rolls back on failure, but a deploy is idempotent, so you fix it and run it again. `deploy` writes
`deployment.json` to the bucket last (image, source fingerprint, time) for `deployment()`/the UI to read. Required
APIs are enabled on first use, including by `env set`, which can run before the first deploy.

**Images are linux/amd64.** Cloud Run doesn't run ARM. On Apple Silicon that means building under emulation,
which is slow for compiled dependencies. `build_and_push` already takes a platform; the README needs to say this.

**Environment variables: one Secret Manager secret per variable**, named `<stack>-<NAME>` and labelled
`taskbird-stack` and `taskbird-secret=true|false`. `list()` reads the values of non-secret ones only. It costs
about $0.06 per variable per month; that's simpler than splitting plain variables out into GCS.

## Configuration

```toml
[tool.taskbird.targets.prod]
backend = "gcp"
project_id = "acme-prod"      # optional: else the ADC / gcloud default
region = "us-central1"        # optional: else the gcloud default
# stack, schedules, retention_days, attachment_retention_days: same as AWS

[tool.taskbird.gcp]
roles = ["roles/bigquery.dataViewer"]   # granted to every pool's service account, on the project

[tool.taskbird.gcp.pools.reports]
roles = ["roles/storage.objectCreator"]
```

I'm using `project_id` instead of `project`, because "project" already means the Python project throughout the
README. For narrower grants on your own resources, `deploy` prints each pool's service account email.
Credentials come from Application Default Credentials (`gcloud auth application-default login`). For networking
(Direct VPC egress) we wait until someone asks: the default egress reaches Google APIs and the internet.

## Dependencies

Put the GCP clients (`google-cloud-storage`, `-pubsub`, `-run`, `-secret-manager`, `-scheduler`,
`-artifact-registry`, `-resource-manager`) in a `taskbird[gcp]` extra. **I recommend also moving boto3 to
`taskbird[aws]` now**, while we're at 0.1: GCP users shouldn't have to install boto3, and the change only gets more
expensive to make later. Your project depends on the extra, so it ends up in `uv.lock` and in the image.

## Phases

1. **Shared groundwork**: worker idle-exit; deploy/destroy dispatch through `_backend`; backend-neutral wording in
   the UI ("metrics ↗" title, the Fargate cost tooltip) and the CLI's hints.
2. **Runtime**: `GCSRunStore`, `PubSubQueue`, `SecretManagerEnvStore`, `GCPBackend` (`pool_status`,
   `hourly_price` from Cloud Run job prices, `wake`, `claim_tick`, worker lookup and stop), and an `http-scheduler`
   command that serves one tick per POST. Test it against the GCS and Pub/Sub emulators, or with fakes like the AWS tests.
3. **Deploy/destroy**: Artifact Registry repo and login, bucket with lifecycle rules, topics/subscriptions, service
   accounts and bindings, jobs, scheduler service and Cloud Scheduler job, pruning of removed pools.
4. **Docs**: requirements, "Deploying to GCP", costs, retention (GCS lifecycle `matchesPrefix`).

## Rough idle cost (verify against current prices)

Cloud Scheduler: 1 job, free (3 per billing account). Scheduler service: ~43k short requests a month, inside Cloud
Run's free tier. GCS: a few class A operations per tick, roughly $0.50. Secret Manager: $0.06 per variable. Pub/Sub,
Artifact Registry storage: cents. That's about **$1 a month**, with no per-pool alarm cost.

## Open questions

- Execution start latency. If a job execution takes much longer to start than Fargate's minute or two, the
  `min_workers=0` story gets worse. Measure it before committing.
- When `min_workers` and `max_workers` are equal, the scheduler keeps exactly N executions. Is it worth anything
  more?
- Do workers need to start executions themselves (`run.jobs.run` on every pool's job, for `enqueue()`), or is
  waiting up to a minute for the next tick enough? AWS wakes pools straight away, so I've assumed we keep that.
