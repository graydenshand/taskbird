# ezup

The easy orchestrator for Python.

altnames:

- py-task
- rythym

Demo project ideas:

- News aggregator (weekly summary of news)
- Real estate report (monthly summary of new listings)
- Daily inspiration
- Reminders

## Monitoring

```sh
ezup ui                  # browse run history for the local backend
ezup --backend aws ui    # ... or a deployment, using your own AWS credentials
```

Serves a page on localhost that lists recent runs, shows their errors, and can
queue a task outside its schedule. Nothing extra is deployed for it.

## Deploying to AWS

```sh
ezup --backend aws deploy         # build + push the image, create/update the stack
ezup --backend aws destroy        # delete everything, including run history
ezup --backend aws enqueue hello  # queue a run of `hello`, outside its schedule
```

Uses your normal AWS credentials and region (`AWS_PROFILE`, `AWS_REGION`, ...)
and needs Docker. Each project becomes one CloudFormation stack, `ezup-<project name>`:
an S3 bucket for run history, an SQS queue and Fargate service per pool, and a
Lambda scheduler that EventBridge invokes every minute.

Pools set their size and scaling:

```python
pool = ezup.Pool("etl", cpu=1, memory=2, min_workers=0, max_workers=10,
                 idle_timeout=timedelta(minutes=10),
                 policies=["arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"])
```

Workers run in the default VPC's public subnets (outbound only, no NAT gateway).
To use other subnets:

```toml
[tool.ezup.aws]
subnets = ["subnet-0123...", "subnet-4567..."]
assign_public_ip = false  # private subnets need a NAT gateway or VPC endpoints
```
