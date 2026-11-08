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
task on a cheap pool can enqueue the heavy work onto a bigger pool.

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
taskbird --backend aws env set CRM_API_KEY           # the deployment's variables
```

`taskbird ui` can also list, set and delete them.

Names are letters, digits and `_`, not starting with a digit. Names starting
with `TASKBIRD_` or `AWS_` are reserved: taskbird and the AWS SDK configure workers
with them.

Each backend has its own variables. Locally they're stored unencrypted in
`.taskbird/env.json` (owner-only, git-ignored), like a `.env` file. On AWS
they're SSM Parameter Store parameters under `/taskbird-<project name>/`: secrets
as SecureStrings, the rest as Strings. Standard parameters are free. Workers
can read them, and the scheduler can't. They can be set before the first
deploy, and `taskbird destroy` deletes them.

## Monitoring

```sh
taskbird tasks               # list every task, as <pool>.<task>, and what triggers it
taskbird ui                  # browse run history for the local backend
taskbird --backend aws ui    # ... or a deployment, using your own AWS credentials
```

Serves a page on localhost that lists recent runs, shows their errors, and can
queue a task outside its schedule. Nothing extra is deployed for it.

## Deploying to AWS

```sh
taskbird --backend aws deploy                 # build + push the image, create/update the stack
taskbird --backend aws destroy                # delete everything, including run history and environment variables
taskbird --backend aws enqueue default.hello  # queue a run of `default.hello`, outside its schedule
```

Uses your normal AWS credentials and region (`AWS_PROFILE`, `AWS_REGION`, ...)
and needs Docker. Each project becomes one CloudFormation stack, `taskbird-<project name>`:
an S3 bucket for run history, an SQS queue and Fargate service per pool, and a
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
    policies=["arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"],
)
```

Workers run in the default VPC's public subnets (outbound only, no NAT gateway).
To use other subnets:

```toml
[tool.taskbird.aws]
subnets = ["subnet-0123...", "subnet-4567..."]
assign_public_ip = false  # private subnets need a NAT gateway or VPC endpoints
```
