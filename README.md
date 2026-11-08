# taskbird

The easy orchestrator for Python.

Demo project ideas:

- News aggregator (weekly summary of news)
- Real estate report (monthly summary of new listings)
- Daily inspiration
- Ingest a data source that updates regularly (eg. weather, economic, sports)
- Run / train a model - predict sports winners
- Image / video processing

## When to use `run_after`

`run_after` is for a task that **consumes** another task's output, not for
splitting one job into steps. A good fit is a dataset and the report that reads
it:

```python
@pool.task(run_every=timedelta(hours=1))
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
def transcribe_new_videos(): ...


@small.task(run_every=timedelta(minutes=10))
def check_for_new_videos():
    if new_videos():
        taskbird.enqueue(transcribe_new_videos)
```

Inside a task, the run is queued straight away, so it runs even if the calling task fails
afterwards. It records which run queued it. Outside a worker, in a script or notebook,
`enqueue()` uses the same target as the CLI: `TASKBIRD_TARGET`, else `default_target`,
else `local`.

Prefer `run_after` when one task should always follow another: it's declared up front,
so `taskbird tasks` shows it. The advice above about pipelines applies to `enqueue()` too.

## Attachments

Tasks can keep files with their run, such as reports, datasets and plots, and download them from `taskbird ui`:

```python
@pool.task(run_every=timedelta(days=1))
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

`attach()` only works in the thread that runs the task. Calling it from a thread the task started raises an error.

## Environment variables

Tasks read configuration, API keys, passwords and other credentials from
environment variables:

```python
@pool.task(run_every=timedelta(hours=1))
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

## Monitoring

```sh
taskbird tasks               # list every task, as <pool>.<task>, and what triggers it
taskbird ui                  # browse run history for the local target
taskbird --target prod ui    # ... or a deployment, using your own AWS credentials
```

Serves a page on localhost that lists recent runs, shows their errors, and can
queue a task outside its schedule, and switch between targets. Nothing extra is deployed for it.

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
    min_workers=0,
    max_workers=10,
    idle_timeout=timedelta(minutes=10),
)
```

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
