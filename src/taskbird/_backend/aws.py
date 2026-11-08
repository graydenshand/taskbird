"""AWS deployment: one CloudFormation stack per project.

- S3 bucket: run records (runs/<run_id>.json), their output
  (logs/<run_id>.log), their attachments (attachments/<run_id>/<name>) and
  scheduler state
- Per pool: SQS queue (plus dead letter queue), ECS Fargate service, and
  autoscaling on queue depth
- Scheduler: Lambda invoked once a minute by EventBridge. It also starts a
  worker itself when it queues runs for a pool scaled to zero, since waiting
  for SQS metrics to trigger scale-out can take minutes.

Every container runs the project image with taskbird's own CLI and TASKBIRD_APP,
TASKBIRD_BACKEND=aws, TASKBIRD_STACK and TASKBIRD_BUCKET set:

- Worker (fargate service per pool): `python -m taskbird start --pool <name>`
- Scheduler (lambda): `python -m taskbird lambda-scheduler`, one `Scheduler.tick` per invocation

The ECR repository lives outside the stack, because the image has to be
pushed before the stack can reference it. So do environment variables (SSM
parameters under /<stack>/), so they can be set before the first deploy;
`taskbird destroy` deletes both.
"""

import base64
import json
import math
import mimetypes
import os
import re
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import BinaryIO
from urllib.request import Request, urlopen

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from taskbird import Pool, TaskRun
from taskbird._attachments import Attachment
from taskbird._config import taskbird_config
from taskbird._images import LINUX_AMD64, LINUX_ARM64, Image, build_and_push, docker_login
from taskbird._runs import run_id_floor, utcnow
from taskbird._scheduler import Scheduler, downstream
from taskbird._source import source_fingerprint

from .abc import (
    Backend,
    BackendError,
    Deployment,
    EnvStore,
    Message,
    Queue,
    RunStore,
    Var,
    check_var_name,
)

# How ECS and Lambda spell each Docker platform; both run either architecture
ECS_ARCHITECTURES = {LINUX_ARM64: "ARM64", LINUX_AMD64: "X86_64"}
LAMBDA_ARCHITECTURES = {LINUX_ARM64: "arm64", LINUX_AMD64: "x86_64"}

# Claimed messages stay invisible while a heartbeat keeps extending them, so
# runs can be long but a crashed worker's run reappears within a minute
VISIBILITY_TIMEOUT = 60
HEARTBEAT_INTERVAL = 20
# Runs that crash their worker this many times go to the dead letter queue
MAX_RECEIVES = 3
# The longest ECS task scale-in protection allows, in minutes
MAX_PROTECTION = 2880

# Runs the scheduler queued, published per pool so scaling sees them right away
METRIC_NAMESPACE = "taskbird"
QUEUED_METRIC = "Queued"

MISSING_QUEUE_CODES = ("QueueDoesNotExist", "AWS.SimpleQueueService.NonExistentQueue")

RUNS_PREFIX = "runs/"
# Outside runs/, so listing runs doesn't list logs too
LOGS_PREFIX = "logs/"
ATTACHMENTS_PREFIX = "attachments/"
LAST_TICK_KEY = "scheduler/last_tick"


class DeployError(BackendError):
    """The deployment couldn't be completed."""


# Runtime: the backend workers and the scheduler use inside AWS


class SQSQueue(Queue):
    """A pool's SQS queue."""

    def __init__(self, sqs, url: str):
        self.sqs = sqs
        self.url = url
        self._heartbeats: dict[str, threading.Event] = {}

    def put(self, run: TaskRun) -> None:
        self.sqs.send_message(QueueUrl=self.url, MessageBody=run.to_json())

    def get(self, timeout: float) -> Message | None:
        # SQS long polls for at most 20 seconds
        response = self.sqs.receive_message(
            QueueUrl=self.url, MaxNumberOfMessages=1, WaitTimeSeconds=min(20, math.ceil(timeout))
        )
        if not response.get("Messages"):
            return None
        message = response["Messages"][0]
        receipt = message["ReceiptHandle"]
        stop = threading.Event()
        self._heartbeats[receipt] = stop
        threading.Thread(target=self._heartbeat, args=(receipt, stop), daemon=True).start()
        return Message(TaskRun.from_json(message["Body"]), receipt)

    def _heartbeat(self, receipt: str, stop: threading.Event):
        while not stop.wait(HEARTBEAT_INTERVAL):
            self.sqs.change_message_visibility(
                QueueUrl=self.url, ReceiptHandle=receipt, VisibilityTimeout=VISIBILITY_TIMEOUT
            )

    def ack(self, message: Message) -> None:
        self._heartbeats.pop(message.receipt).set()
        self.sqs.delete_message(QueueUrl=self.url, ReceiptHandle=message.receipt)


class S3RunStore(RunStore):
    """Run records as one JSON object per run."""

    def __init__(self, s3, bucket: str):
        self.s3 = s3
        self.bucket = bucket

    def put(self, run: TaskRun) -> None:
        self.s3.put_object(
            Bucket=self.bucket,
            Key=f"{RUNS_PREFIX}{run.run_id}.json",
            Body=run.to_json().encode(),
            ContentType="application/json",
        )

    def get(self, run_id: str) -> TaskRun | None:
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=f"{RUNS_PREFIX}{run_id}.json")
        except self.s3.exceptions.NoSuchKey:
            return None
        return TaskRun.from_json(response["Body"].read().decode())

    def put_log(self, run_id: str, text: str) -> None:
        self.s3.put_object(
            Bucket=self.bucket,
            Key=f"{LOGS_PREFIX}{run_id}.log",
            Body=text.encode(),
            ContentType="text/plain; charset=utf-8",
        )

    def get_log(self, run_id: str) -> str | None:
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=f"{LOGS_PREFIX}{run_id}.log")
        except self.s3.exceptions.NoSuchKey:
            return None
        return response["Body"].read().decode()

    def put_attachment(self, run_id: str, name: str, data: BinaryIO) -> None:
        # upload_fileobj streams large files in parts rather than reading them into memory
        content_type = mimetypes.guess_type(name)[0] or "application/octet-stream"
        self.s3.upload_fileobj(
            data, self.bucket, f"{ATTACHMENTS_PREFIX}{run_id}/{name}", ExtraArgs={"ContentType": content_type}
        )

    def list_attachments(self, run_id: str) -> list[Attachment]:
        prefix = f"{ATTACHMENTS_PREFIX}{run_id}/"
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return [
            Attachment(obj["Key"].removeprefix(prefix), obj["Size"], obj["LastModified"])
            for page in pages
            for obj in page.get("Contents", [])
        ]

    def open_attachment(self, run_id: str, name: str) -> BinaryIO | None:
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=f"{ATTACHMENTS_PREFIX}{run_id}/{name}")
        except self.s3.exceptions.NoSuchKey:
            return None
        return response["Body"]

    def list_ids(self, since: datetime) -> list[str]:
        # Keys list in ascending order and run ids sort by creation time, so
        # StartAfter skips straight to `since` instead of listing all history
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=RUNS_PREFIX, StartAfter=RUNS_PREFIX + run_id_floor(since)
        )
        return [
            obj["Key"].removeprefix(RUNS_PREFIX).removesuffix(".json")
            for page in pages
            for obj in page.get("Contents", [])
        ]


class SSMEnvStore(EnvStore):
    """Environment variables as SSM parameters under /<stack>/.

    Secrets are SecureStrings, encrypted with the account's default aws/ssm
    key; other variables are plain Strings. Standard parameters are free;
    values over 4 KB are stored as advanced parameters, which aren't.
    """

    def __init__(self, ssm, stack: str):
        self.ssm = ssm
        self.path = env_path(stack)

    def _parameters(self, decrypt: bool) -> list[dict]:
        with _aws_errors():
            pages = self.ssm.get_paginator("get_parameters_by_path").paginate(
                Path=self.path.rstrip("/"), Recursive=False, WithDecryption=decrypt
            )
            return [param for page in pages for param in page["Parameters"]]

    def values(self) -> dict[str, str]:
        return {param["Name"].removeprefix(self.path): param["Value"] for param in self._parameters(decrypt=True)}

    def put(self, name: str, value: str, secret: bool) -> None:
        with _aws_errors():
            self.ssm.put_parameter(
                Name=self.path + check_var_name(name),
                Value=value,
                Type="SecureString" if secret else "String",
                Overwrite=True,
                Tier="Intelligent-Tiering",
            )

    def delete(self, name: str) -> bool:
        with _aws_errors():
            try:
                self.ssm.delete_parameter(Name=self.path + check_var_name(name))
            except self.ssm.exceptions.ParameterNotFound:
                return False
        return True

    def list(self) -> list[Var]:
        # Without decryption, a SecureString's value is ciphertext: it's dropped, never shown
        found = []
        for param in self._parameters(decrypt=False):
            secret = param["Type"] == "SecureString"
            name = param["Name"].removeprefix(self.path)
            found.append(Var(name, secret, None if secret else param["Value"], param.get("LastModifiedDate")))
        return sorted(found, key=lambda var: var.name)

    def delete_all(self) -> int:
        """Delete every variable, returning how many there were."""
        names = [self.path + var.name for var in self.list()]
        with _aws_errors():
            for i in range(0, len(names), 10):  # delete_parameters takes at most 10
                self.ssm.delete_parameters(Names=names[i : i + 10])
        return len(names)


class AWSBackend(Backend):
    """SQS queue per pool, run records in S3."""

    def __init__(self, stack: str, bucket: str):
        self.stack = stack
        self.bucket = bucket
        self.s3 = boto3.client("s3")
        self.sqs = boto3.client("sqs")
        self.ecs = boto3.client("ecs")
        self.cloudwatch = boto3.client("cloudwatch")
        self._run_store = S3RunStore(self.s3, bucket)
        self._queues: dict[str, SQSQueue] = {}

    @classmethod
    def from_env(cls) -> AWSBackend:
        """The backend a deployed container is configured for."""
        return cls(os.environ["TASKBIRD_STACK"], os.environ["TASKBIRD_BUCKET"])

    @classmethod
    def from_stack(cls, project: str | None) -> AWSBackend:
        """The backend for a project's deployment, looked up from outside it."""
        stack = stack_name(project)
        with _aws_errors():
            try:
                outputs = boto3.client("cloudformation").describe_stacks(StackName=stack)
            except ClientError as e:
                if "does not exist" in str(e):
                    raise DeployError(f"{stack} isn't deployed. Run `taskbird --backend aws deploy` first.") from None
                raise
        bucket = next(
            output["OutputValue"]
            for output in outputs["Stacks"][0].get("Outputs", [])
            if output["OutputKey"] == "Bucket"
        )
        return cls(stack, bucket)

    def queue(self, pool_name: str) -> Queue:
        # Cached: a warm Lambda serves many ticks from one process
        if pool_name not in self._queues:
            try:
                url = self.sqs.get_queue_url(QueueName=queue_name(self.stack, pool_name))
            except ClientError as e:
                # SQS reports either code, depending on the protocol botocore speaks
                if e.response["Error"]["Code"] not in MISSING_QUEUE_CODES:
                    raise
                raise DeployError(
                    f"Pool {pool_name!r} isn't deployed. Run `taskbird --backend aws deploy` first."
                ) from None
            self._queues[pool_name] = SQSQueue(self.sqs, url["QueueUrl"])
        return self._queues[pool_name]

    @property
    def run_store(self) -> RunStore:
        return self._run_store

    @contextmanager
    def running(self):
        # Fargate workers are protected from scale-in while they execute a run,
        # so autoscaling only ever stops idle workers
        agent = os.environ.get("ECS_AGENT_URI")
        if agent is None:
            yield
            return
        _set_task_protection(agent, True)
        try:
            yield
        finally:
            _set_task_protection(agent, False)

    def wake(self, pool: Pool, queued: int):
        """Make sure an autoscaled pool will pick up runs that were just queued.

        The Queued metric feeds the scaling alarms, so they count the runs
        before SQS reports them, and it keeps the idle alarm from scaling a
        just-woken pool straight back to zero.
        """
        if pool.min_workers == pool.max_workers:
            return
        self.cloudwatch.put_metric_data(
            Namespace=METRIC_NAMESPACE,
            MetricData=[
                {
                    "MetricName": QUEUED_METRIC,
                    "Dimensions": _queued_dimensions(self.stack, pool.pool_name),
                    "Value": queued,
                    "Unit": "Count",
                }
            ],
        )
        if pool.min_workers > 0:
            return
        service = self.ecs.describe_services(cluster=self.stack, services=[pool.pool_name])
        if service["services"][0]["desiredCount"] == 0:
            self.ecs.update_service(cluster=self.stack, service=pool.pool_name, desiredCount=1)
            print(f"Started a worker for pool {pool.pool_name}")

    def claim_tick(self, now: datetime) -> datetime | None:
        """Claim the scheduler window since the previous tick and return its start.

        A conditional write lets only one invocation claim each window, so
        overlapping or repeated invocations can't enqueue a run twice. None
        when there's nothing to claim: the first tick, or another invocation
        got there first.
        """
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=LAST_TICK_KEY)
        except self.s3.exceptions.NoSuchKey:
            last_tick, condition = None, {"IfNoneMatch": "*"}
        else:
            last_tick = datetime.fromisoformat(response["Body"].read().decode())
            condition = {"IfMatch": response["ETag"]}
            if now <= last_tick:
                return None
        try:
            self.s3.put_object(Bucket=self.bucket, Key=LAST_TICK_KEY, Body=now.isoformat().encode(), **condition)
        except ClientError as e:
            if e.response["Error"]["Code"] in ("PreconditionFailed", "ConditionalRequestConflict"):
                return None
            raise
        return last_tick


def _set_task_protection(agent_uri: str, enabled: bool):
    body = {"ProtectionEnabled": enabled}
    if enabled:
        body["ExpiresInMinutes"] = MAX_PROTECTION
    request = Request(
        f"{agent_uri}/task-protection/v1/state",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    # Best effort: an unprotected worker is still a working worker
    try:
        urlopen(request, timeout=10).close()
    except OSError as e:
        print(f"Couldn't update task scale-in protection: {e}", file=sys.stderr)


def serve_lambda(handler):
    """Serve invocations over the Lambda runtime API.

    The project image is a plain Python image, so it speaks the runtime API
    itself instead of depending on awslambdaric.
    """
    base = f"http://{os.environ['AWS_LAMBDA_RUNTIME_API']}/2018-06-01/runtime/invocation"
    while True:
        with urlopen(f"{base}/next") as response:
            request_id = response.headers["Lambda-Runtime-Aws-Request-Id"]
            event = json.load(response)
        try:
            path, body = "response", handler(event)
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            path, body = (
                "error",
                {
                    "errorMessage": str(e),
                    "errorType": type(e).__name__,
                    "stackTrace": traceback.format_exc().splitlines(),
                },
            )
        request = Request(f"{base}/{request_id}/{path}", data=json.dumps(body).encode())
        urlopen(request).close()


def serve_lambda_scheduler(backend: AWSBackend, pools: list[Pool]):
    """Run one scheduler tick per Lambda invocation."""

    def handler(event):
        now = utcnow()
        last_tick = backend.claim_tick(now)
        if last_tick is None:
            return {"queued": []}
        runs = Scheduler(backend, pools, last_tick).tick(now)
        for run in runs:
            print(f"Queued {run.pool}/{run.task} as {run.run_id}")
        for pool in pools:
            queued = sum(run.pool == pool.pool_name for run in runs)
            if queued:
                backend.wake(pool, queued)
        return {"queued": [run.run_id for run in runs]}

    serve_lambda(handler)


# Deployment


def stack_name(project: str | None) -> str:
    """The CloudFormation stack (and ECR repository) name for a project."""
    if project is None:
        raise DeployError("Deploying needs a project name: pass --app, or set a [project] name in pyproject.toml.")
    return "taskbird-" + re.sub(r"[^a-z0-9]+", "-", project.lower()).strip("-")


def env_path(stack: str) -> str:
    """The SSM parameter path a project's environment variables live under."""
    return f"/{stack}/"


def queue_name(stack: str, pool_name: str) -> str:
    return f"{stack}-{pool_name}"


def _queued_dimensions(stack: str, pool_name: str) -> list[dict]:
    return [{"Name": "Stack", "Value": stack}, {"Name": "Pool", "Value": pool_name}]


def ensure_repository(ecr, name: str) -> str:
    """Create the ECR repository if it doesn't exist and return its URI."""
    try:
        response = ecr.describe_repositories(repositoryNames=[name])
    except ecr.exceptions.RepositoryNotFoundException:
        response = ecr.create_repository(repositoryName=name)
        # Each deploy pushes a new :latest and leaves the old image untagged;
        # keep a few for rollbacks and expire the rest
        ecr.put_lifecycle_policy(
            repositoryName=name,
            lifecyclePolicyText=json.dumps(
                {
                    "rules": [
                        {
                            "rulePriority": 1,
                            "description": "Expire old images",
                            "selection": {
                                "tagStatus": "untagged",
                                "countType": "imageCountMoreThan",
                                "countNumber": 10,
                            },
                            "action": {"type": "expire"},
                        }
                    ]
                }
            ),
        )
        return response["repository"]["repositoryUri"]
    return response["repositories"][0]["repositoryUri"]


def ecr_login(ecr):
    """Log Docker in to the account's ECR registry. Tokens last 12 hours."""
    auth = ecr.get_authorization_token()["authorizationData"][0]
    username, password = base64.b64decode(auth["authorizationToken"]).decode().split(":", 1)
    docker_login(auth["proxyEndpoint"], username, password)


def push_image(ecr, root: Path, repository: str) -> Image:
    """Build the project image and push it to ECR, creating the repository if needed."""
    uri = ensure_repository(ecr, repository)
    ecr_login(ecr)
    return build_and_push(root, uri)


@dataclass(frozen=True)
class Network:
    """Where Fargate workers run. They only make outbound connections."""

    vpc_id: str
    subnets: list[str]
    assign_public_ip: bool


def find_network(ec2, config: dict) -> Network:
    """The subnets under [tool.taskbird.aws], else the default VPC's.

    Default VPC subnets are public, so workers get public IPs to reach AWS
    APIs and ECR without a NAT gateway. Inbound traffic is still blocked.
    """
    subnets = config.get("subnets")
    if subnets is None:
        vpcs = ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}])["Vpcs"]
        if not vpcs:
            raise DeployError(
                "This region has no default VPC. Set `subnets` under [tool.taskbird.aws] in pyproject.toml."
            )
        vpc_id = vpcs[0]["VpcId"]
        response = ec2.describe_subnets(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "default-for-az", "Values": ["true"]},
            ]
        )
        subnets = [subnet["SubnetId"] for subnet in response["Subnets"]]
    else:
        vpc_ids = {s["VpcId"] for s in ec2.describe_subnets(SubnetIds=subnets)["Subnets"]}
        if len(vpc_ids) != 1:
            raise DeployError("The subnets under [tool.taskbird.aws] must all be in one VPC.")
        vpc_id = vpc_ids.pop()
    return Network(vpc_id, subnets, config.get("assign_public_ip", True))


def logical_id(pool_name: str) -> str:
    """A CloudFormation logical id for a pool, e.g. 'etl-jobs' -> 'EtlJobs'."""
    return "".join(part[:1].upper() + part[1:] for part in re.split(r"[-_]", pool_name))


def _sub(template: str) -> dict:
    return {"Fn::Sub": template}


def _assume_role(service: str) -> dict:
    return {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": service}, "Action": "sts:AssumeRole"}],
    }


def _policy(name: str, statements: list[dict]) -> dict:
    return {"PolicyName": name, "PolicyDocument": {"Version": "2012-10-17", "Statement": statements}}


def _bucket_statements(*actions: str) -> list[dict]:
    return [
        {"Effect": "Allow", "Action": list(actions), "Resource": _sub("${Bucket.Arn}/*")},
        # Without ListBucket, reading a missing key is AccessDenied rather than NoSuchKey
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": _sub("${Bucket.Arn}")},
    ]


def _backlog_metrics(stack: str, pool_name: str, queue_id: str) -> list[dict]:
    """Messages waiting plus messages being worked on, per minute.

    SQS reports late, so runs the scheduler just queued count too. They're
    usually also in the queue, so the two are combined with MAX, not added.
    """

    def stat(id_, namespace, metric_name, dimensions, statistic):
        return {
            "Id": id_,
            "ReturnData": False,
            "MetricStat": {
                "Metric": {
                    "Namespace": namespace,
                    "MetricName": metric_name,
                    "Dimensions": dimensions,
                },
                "Period": 60,
                "Stat": statistic,
            },
        }

    queue = [{"Name": "QueueName", "Value": {"Fn::GetAtt": [queue_id, "QueueName"]}}]
    return [
        stat("visible", "AWS/SQS", "ApproximateNumberOfMessagesVisible", queue, "Maximum"),
        stat("inflight", "AWS/SQS", "ApproximateNumberOfMessagesNotVisible", queue, "Maximum"),
        stat(
            "queued",
            METRIC_NAMESPACE,
            QUEUED_METRIC,
            _queued_dimensions(stack, pool_name),
            "Sum",
        ),
        {"Id": "depth", "Expression": "FILL(visible, 0) + FILL(inflight, 0)", "ReturnData": False},
        {
            "Id": "backlog",
            "Expression": "MAX([depth, FILL(queued, 0)])",
            "Label": "Backlog",
            "ReturnData": True,
        },
    ]


def _scale_out_steps(max_workers: int) -> list[dict]:
    """One worker per run in the backlog, up to max_workers.

    Step bounds are relative to the alarm threshold of 1, so backlog b falls in
    [b - 1, b). Policies allow 20 steps, so large pools scale in coarser jumps.
    """
    capacities = sorted({math.ceil(max_workers * i / 20) for i in range(1, 21)})
    steps = []
    lower = 0
    for capacity in capacities:
        step = {"MetricIntervalLowerBound": lower, "ScalingAdjustment": capacity}
        if capacity < max_workers:
            step["MetricIntervalUpperBound"] = capacity
        steps.append(step)
        lower = capacity
    return steps


def _trigger_statements(stack: str, targets: list[Pool]) -> list[dict]:
    """What a worker needs to queue and wake runs in `targets`, for run_after."""
    if not targets:
        return []
    return [
        {
            "Effect": "Allow",
            "Action": ["sqs:GetQueueUrl", "sqs:SendMessage"],
            "Resource": [{"Fn::GetAtt": [f"{logical_id(target.pool_name)}Queue", "Arn"]} for target in targets],
        },
        {
            "Effect": "Allow",
            "Action": "cloudwatch:PutMetricData",
            "Resource": "*",
            "Condition": {"StringEquals": {"cloudwatch:namespace": METRIC_NAMESPACE}},
        },
        {
            "Effect": "Allow",
            "Action": ["ecs:DescribeServices", "ecs:UpdateService"],
            "Resource": [
                _sub(
                    "arn:${AWS::Partition}:ecs:${AWS::Region}:${AWS::AccountId}"
                    f":service/{stack}/{target.pool_name}"
                )
                for target in targets
            ],
        },
    ]


def _pool_resources(stack: str, pool: Pool, image: Image, network: Network, env: dict, targets: list[Pool]) -> dict:
    """A pool's queue, workers and scaling. `targets` are the pools its tasks trigger."""
    id_ = logical_id(pool.pool_name)
    queue = queue_name(stack, pool.pool_name)
    resources = {
        f"{id_}DeadLetterQueue": {
            "Type": "AWS::SQS::Queue",
            "Properties": {"QueueName": f"{queue}-dlq", "MessageRetentionPeriod": 1209600},
        },
        f"{id_}Queue": {
            "Type": "AWS::SQS::Queue",
            "Properties": {
                "QueueName": queue,
                "VisibilityTimeout": VISIBILITY_TIMEOUT,
                "RedrivePolicy": {
                    "deadLetterTargetArn": {"Fn::GetAtt": [f"{id_}DeadLetterQueue", "Arn"]},
                    "maxReceiveCount": MAX_RECEIVES,
                },
            },
        },
        f"{id_}LogGroup": {
            "Type": "AWS::Logs::LogGroup",
            "Properties": {"LogGroupName": f"/taskbird/{stack}/{pool.pool_name}", "RetentionInDays": 30},
        },
        f"{id_}TaskRole": {
            "Type": "AWS::IAM::Role",
            "Properties": {
                "AssumeRolePolicyDocument": _assume_role("ecs-tasks.amazonaws.com"),
                **({"ManagedPolicyArns": pool.policies} if pool.policies else {}),
                "Policies": [
                    _policy(
                        "taskbird-worker",
                        [
                            *_bucket_statements("s3:GetObject", "s3:PutObject"),
                            {
                                "Effect": "Allow",
                                "Action": [
                                    "sqs:GetQueueUrl",
                                    "sqs:ReceiveMessage",
                                    "sqs:ChangeMessageVisibility",
                                    "sqs:DeleteMessage",
                                ],
                                "Resource": {"Fn::GetAtt": [f"{id_}Queue", "Arn"]},
                            },
                            {
                                # Read-only: variables are set from outside, with `taskbird env set`.
                                # SecureStrings use the aws/ssm key, which any principal
                                # allowed to read the parameter may decrypt with.
                                # GetParametersByPath is authorized against the path itself
                                "Effect": "Allow",
                                "Action": "ssm:GetParametersByPath",
                                "Resource": _sub(
                                    "arn:${AWS::Partition}:ssm:${AWS::Region}:${AWS::AccountId}"
                                    f":parameter{env_path(stack).rstrip('/')}"
                                ),
                            },
                            {
                                "Effect": "Allow",
                                "Action": "ecs:UpdateTaskProtection",
                                "Resource": _sub(
                                    "arn:${AWS::Partition}:ecs:${AWS::Region}:${AWS::AccountId}:task/${Cluster}/*"
                                ),
                            },
                            *_trigger_statements(stack, targets),
                        ],
                    )
                ],
            },
        },
        f"{id_}TaskDefinition": {
            "Type": "AWS::ECS::TaskDefinition",
            "Properties": {
                "Family": queue,
                "Cpu": str(round(pool.cpu * 1024)),
                "Memory": str(round(pool.memory * 1024)),
                "NetworkMode": "awsvpc",
                "RequiresCompatibilities": ["FARGATE"],
                "RuntimePlatform": {
                    "CpuArchitecture": ECS_ARCHITECTURES[image.platform],
                    "OperatingSystemFamily": "LINUX",
                },
                "ExecutionRoleArn": {"Fn::GetAtt": ["ExecutionRole", "Arn"]},
                "TaskRoleArn": {"Fn::GetAtt": [f"{id_}TaskRole", "Arn"]},
                "ContainerDefinitions": [
                    {
                        "Name": "worker",
                        "Image": image.uri,
                        "Essential": True,
                        "Command": ["python", "-m", "taskbird", "start", "--pool", pool.pool_name],
                        "Environment": [{"Name": k, "Value": v} for k, v in env.items()],
                        "LogConfiguration": {
                            "LogDriver": "awslogs",
                            "Options": {
                                "awslogs-group": {"Ref": f"{id_}LogGroup"},
                                "awslogs-region": {"Ref": "AWS::Region"},
                                "awslogs-stream-prefix": "worker",
                            },
                        },
                    }
                ],
            },
        },
        f"{id_}Service": {
            "Type": "AWS::ECS::Service",
            "Properties": {
                "ServiceName": pool.pool_name,
                "Cluster": {"Ref": "Cluster"},
                "LaunchType": "FARGATE",
                "TaskDefinition": {"Ref": f"{id_}TaskDefinition"},
                "DesiredCount": pool.min_workers,
                "NetworkConfiguration": {
                    "AwsvpcConfiguration": {
                        "Subnets": network.subnets,
                        "SecurityGroups": [{"Ref": "SecurityGroup"}],
                        "AssignPublicIp": "ENABLED" if network.assign_public_ip else "DISABLED",
                    }
                },
                # Fail the deploy fast if workers can't start, instead of retrying for hours
                "DeploymentConfiguration": {"DeploymentCircuitBreaker": {"Enable": True, "Rollback": True}},
                "EnableECSManagedTags": True,
                "PropagateTags": "SERVICE",
                "Tags": [{"Key": "taskbird:pool", "Value": pool.pool_name}],
            },
        },
    }
    if pool.min_workers == pool.max_workers:
        return resources

    # Scale on backlog: out to one worker per run (up to max_workers), and back
    # in to min_workers once the queue has been empty for idle_timeout. Workers
    # running a run are protected from scale-in, so only idle ones are stopped.
    idle_minutes = max(1, math.ceil(pool.idle_timeout.total_seconds() / 60))
    resources |= {
        f"{id_}ScalableTarget": {
            "Type": "AWS::ApplicationAutoScaling::ScalableTarget",
            "Properties": {
                "ServiceNamespace": "ecs",
                "ScalableDimension": "ecs:service:DesiredCount",
                "ResourceId": _sub(f"service/${{Cluster}}/${{{id_}Service.Name}}"),
                "MinCapacity": pool.min_workers,
                "MaxCapacity": pool.max_workers,
            },
        },
        f"{id_}ScaleOutPolicy": {
            "Type": "AWS::ApplicationAutoScaling::ScalingPolicy",
            "Properties": {
                "PolicyName": f"{queue}-scale-out",
                "PolicyType": "StepScaling",
                "ScalingTargetId": {"Ref": f"{id_}ScalableTarget"},
                "StepScalingPolicyConfiguration": {
                    "AdjustmentType": "ExactCapacity",
                    "Cooldown": 60,
                    "MetricAggregationType": "Maximum",
                    "StepAdjustments": _scale_out_steps(pool.max_workers),
                },
            },
        },
        f"{id_}ScaleInPolicy": {
            "Type": "AWS::ApplicationAutoScaling::ScalingPolicy",
            "Properties": {
                "PolicyName": f"{queue}-scale-in",
                "PolicyType": "StepScaling",
                "ScalingTargetId": {"Ref": f"{id_}ScalableTarget"},
                "StepScalingPolicyConfiguration": {
                    "AdjustmentType": "ExactCapacity",
                    "Cooldown": 60,
                    "MetricAggregationType": "Maximum",
                    "StepAdjustments": [{"MetricIntervalUpperBound": 0, "ScalingAdjustment": pool.min_workers}],
                },
            },
        },
        f"{id_}BacklogAlarm": {
            "Type": "AWS::CloudWatch::Alarm",
            "Properties": {
                "AlarmDescription": f"Scale out taskbird pool {pool.pool_name}",
                "Metrics": _backlog_metrics(stack, pool.pool_name, f"{id_}Queue"),
                "ComparisonOperator": "GreaterThanOrEqualToThreshold",
                "Threshold": 1,
                "EvaluationPeriods": 1,
                "TreatMissingData": "notBreaching",
                "AlarmActions": [{"Ref": f"{id_}ScaleOutPolicy"}],
            },
        },
        f"{id_}IdleAlarm": {
            "Type": "AWS::CloudWatch::Alarm",
            "Properties": {
                "AlarmDescription": f"Scale in taskbird pool {pool.pool_name}",
                "Metrics": _backlog_metrics(stack, pool.pool_name, f"{id_}Queue"),
                "ComparisonOperator": "LessThanThreshold",
                "Threshold": 1,
                "EvaluationPeriods": idle_minutes,
                "DatapointsToAlarm": idle_minutes,
                # SQS stops reporting metrics for queues that sit idle
                "TreatMissingData": "breaching",
                "AlarmActions": [{"Ref": f"{id_}ScaleInPolicy"}],
            },
        },
    }
    return resources


def build_template(
    stack: str,
    app: str,
    pools: list[Pool],
    image: Image,
    network: Network,
    source: str | None = None,
) -> dict:
    """The CloudFormation template for a project."""
    if len(f"{stack}-scheduler") > 64:
        raise DeployError(f"Project name is too long; {stack!r} must be at most 54 characters.")
    ids = [logical_id(pool.pool_name) for pool in pools]
    if len(set(ids)) != len(ids):
        raise DeployError("Pool names must stay distinct ignoring '-' and '_'.")
    for pool in pools:
        if len(queue_name(stack, pool.pool_name)) > 76:  # room for the "-dlq" suffix
            raise DeployError(f"Pool name {pool.pool_name!r} is too long for project {stack!r}.")

    env = {
        "TASKBIRD_APP": app,
        "TASKBIRD_BACKEND": "aws",
        "TASKBIRD_STACK": stack,
        "TASKBIRD_BUCKET": {"Ref": "Bucket"},
        "PYTHONUNBUFFERED": "1",
    }
    resources = {
        # Retained so the stack can be deleted without emptying it first;
        # `taskbird destroy` empties and deletes it afterwards
        "Bucket": {
            "Type": "AWS::S3::Bucket",
            "DeletionPolicy": "Retain",
            "UpdateReplacePolicy": "Retain",
            "Properties": {
                "PublicAccessBlockConfiguration": {
                    "BlockPublicAcls": True,
                    "BlockPublicPolicy": True,
                    "IgnorePublicAcls": True,
                    "RestrictPublicBuckets": True,
                }
            },
        },
        "Cluster": {"Type": "AWS::ECS::Cluster", "Properties": {"ClusterName": stack}},
        "ExecutionRole": {
            "Type": "AWS::IAM::Role",
            "Properties": {
                "AssumeRolePolicyDocument": _assume_role("ecs-tasks.amazonaws.com"),
                "ManagedPolicyArns": [
                    _sub("arn:${AWS::Partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy")
                ],
            },
        },
        "SecurityGroup": {
            "Type": "AWS::EC2::SecurityGroup",
            "Properties": {
                "GroupDescription": f"taskbird workers for {stack}: outbound only",
                "VpcId": network.vpc_id,
            },
        },
        "SchedulerLogGroup": {
            "Type": "AWS::Logs::LogGroup",
            "Properties": {"LogGroupName": f"/taskbird/{stack}/scheduler", "RetentionInDays": 30},
        },
        "SchedulerRole": {
            "Type": "AWS::IAM::Role",
            "Properties": {
                "AssumeRolePolicyDocument": _assume_role("lambda.amazonaws.com"),
                "ManagedPolicyArns": [
                    _sub("arn:${AWS::Partition}:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole")
                ],
                "Policies": [
                    _policy(
                        "taskbird-scheduler",
                        [
                            *_bucket_statements("s3:GetObject", "s3:PutObject"),
                            {
                                "Effect": "Allow",
                                "Action": ["sqs:GetQueueUrl", "sqs:SendMessage"],
                                "Resource": [{"Fn::GetAtt": [f"{id_}Queue", "Arn"]} for id_ in ids],
                            },
                            {
                                "Effect": "Allow",
                                "Action": "cloudwatch:PutMetricData",
                                "Resource": "*",
                                "Condition": {"StringEquals": {"cloudwatch:namespace": METRIC_NAMESPACE}},
                            },
                            {
                                "Effect": "Allow",
                                "Action": ["ecs:DescribeServices", "ecs:UpdateService"],
                                "Resource": _sub(
                                    "arn:${AWS::Partition}:ecs:${AWS::Region}:${AWS::AccountId}"
                                    f":service/{stack}/*"
                                ),
                            },
                        ],
                    )
                ],
            },
        },
        "SchedulerFunction": {
            "Type": "AWS::Lambda::Function",
            "Properties": {
                "FunctionName": f"{stack}-scheduler",
                "PackageType": "Image",
                "Code": {"ImageUri": image.uri},
                "Architectures": [LAMBDA_ARCHITECTURES[image.platform]],
                "ImageConfig": {
                    "EntryPoint": ["python", "-m", "taskbird"],
                    "Command": ["lambda-scheduler"],
                },
                "Role": {"Fn::GetAtt": ["SchedulerRole", "Arn"]},
                "Timeout": 60,
                "MemorySize": 1024,
                "Environment": {"Variables": env},
                "LoggingConfig": {"LogGroup": {"Ref": "SchedulerLogGroup"}},
            },
        },
        "SchedulerRule": {
            "Type": "AWS::Events::Rule",
            "Properties": {
                "ScheduleExpression": "rate(1 minute)",
                "State": "ENABLED",
                "Targets": [{"Id": "scheduler", "Arn": {"Fn::GetAtt": ["SchedulerFunction", "Arn"]}}],
            },
        },
        "SchedulerPermission": {
            "Type": "AWS::Lambda::Permission",
            "Properties": {
                "Action": "lambda:InvokeFunction",
                "FunctionName": {"Ref": "SchedulerFunction"},
                "Principal": "events.amazonaws.com",
                "SourceArn": {"Fn::GetAtt": ["SchedulerRule", "Arn"]},
            },
        },
    }
    for pool in pools:
        triggered = {target.pool_name for task in pool.tasks for target, _ in downstream(pools, task)}
        targets = [target for target in pools if target.pool_name in triggered]
        resources |= _pool_resources(stack, pool, image, network, env, targets)
    return {
        "AWSTemplateFormatVersion": "2010-09-09",
        "Description": f"taskbird deployment of {stack}",
        "Resources": resources,
        "Outputs": {
            "Bucket": {"Value": {"Ref": "Bucket"}},
            # Read back by `taskbird ui` to show what's deployed
            "Image": {"Value": image.uri},
            **({"Source": {"Value": source}} if source else {}),
        },
    }


def _stack_status(cfn, stack: str) -> str | None:
    try:
        return cfn.describe_stacks(StackName=stack)["Stacks"][0]["StackStatus"]
    except ClientError as e:
        if "does not exist" in str(e):
            return None
        raise


def _event_ids(cfn, stack: str) -> set[str]:
    return {event["EventId"] for event in cfn.describe_stack_events(StackName=stack)["StackEvents"]}


def _watch_stack(cfn, stack: str, seen: set[str]) -> str:
    """Print stack events until the stack settles, and return its final status."""
    while True:
        events = cfn.describe_stack_events(StackName=stack)["StackEvents"]
        for event in reversed(events):
            if event["EventId"] in seen:
                continue
            seen.add(event["EventId"])
            reason = event.get("ResourceStatusReason", "")
            print(f"  {event['LogicalResourceId']}: {event['ResourceStatus']} {reason}".rstrip())
        status = cfn.describe_stacks(StackName=stack)["Stacks"][0]["StackStatus"]
        if not status.endswith("_IN_PROGRESS"):
            return status
        time.sleep(5)


def _empty_bucket(s3, bucket: str):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if objects:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})


def _delete_stack(session, stack: str):
    """Delete the stack, then the bucket it retains."""
    cfn = session.client("cloudformation")
    resources = cfn.describe_stack_resources(StackName=stack)["StackResources"]
    # A stack whose creation failed may never have made the bucket
    buckets = [
        r["PhysicalResourceId"] for r in resources if r["LogicalResourceId"] == "Bucket" and r.get("PhysicalResourceId")
    ]
    cfn.delete_stack(StackName=stack)
    cfn.get_waiter("stack_delete_complete").wait(StackName=stack, WaiterConfig={"Delay": 5, "MaxAttempts": 360})
    # Emptied after the stack is gone, so nothing writes to it in between
    s3 = session.client("s3")
    for bucket in buckets:
        try:
            _empty_bucket(s3, bucket)
            s3.delete_bucket(Bucket=bucket)
        except s3.exceptions.NoSuchBucket:
            continue
        print(f"Deleted bucket {bucket}.")


# Inline templates are limited to 51,200 bytes
TEMPLATE_LIMIT = 51200


def apply_stack(session, stack: str, template: dict):
    """Create or update the stack, printing progress until it settles."""
    cfn = session.client("cloudformation")
    body = json.dumps(template, separators=(",", ":"))
    if len(body) > TEMPLATE_LIMIT:
        raise DeployError(f"The template is {len(body)} bytes, over CloudFormation's limit.")
    status = _stack_status(cfn, stack)
    if status == "ROLLBACK_COMPLETE":
        # A stack whose creation failed can only be deleted, then created again
        print(f"Removing {stack}, whose creation failed earlier...")
        _delete_stack(session, stack)
        status = None

    args = {
        "StackName": stack,
        "TemplateBody": body,
        "Capabilities": ["CAPABILITY_IAM"],
        "Tags": [{"Key": "taskbird:project", "Value": stack}],
    }
    if status is None:
        print(f"Creating stack {stack}...")
        cfn.create_stack(**args)
        seen = set()
    else:
        seen = _event_ids(cfn, stack)
        print(f"Updating stack {stack}...")
        try:
            cfn.update_stack(**args)
        except ClientError as e:
            if "No updates are to be performed" in str(e):
                print("Already up to date.")
                return
            raise
    status = _watch_stack(cfn, stack, seen)
    if status not in ("CREATE_COMPLETE", "UPDATE_COMPLETE"):
        raise DeployError(f"Stack {stack} ended in {status}; see the events above.")


@contextmanager
def _aws_errors():
    try:
        yield
    except (BotoCoreError, ClientError) as e:
        raise DeployError(str(e)) from e


def deploy(root: Path, project: str | None, app: str, pools: list[Pool]):
    """Build and push the project image, then create or update the project's stack."""
    if not pools:
        raise DeployError(f"App {app!r} defines no pools.")
    with _aws_errors():
        session = boto3.Session()
        stack = stack_name(project)
        image = push_image(session.client("ecr"), root, stack)
        network = find_network(session.client("ec2"), taskbird_config(root).get("aws", {}))
        template = build_template(stack, app, pools, image, network, source_fingerprint(root))
        apply_stack(session, stack, template)
    print(f"Deployed {stack} ({image.uri}).")


def deployment(project: str | None) -> Deployment:
    """The project's stack as CloudFormation reports it."""
    stack = stack_name(project)
    with _aws_errors():
        try:
            info = boto3.client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]
        except ClientError as e:
            if "does not exist" in str(e):
                return Deployment(name=stack, deployed=False)
            raise
    status = info["StackStatus"]
    outputs = {output["OutputKey"]: output["OutputValue"] for output in info.get("Outputs", [])}
    return Deployment(
        name=stack,
        # A stack whose creation failed (ROLLBACK_COMPLETE) has no working resources
        deployed=status not in ("ROLLBACK_COMPLETE", "DELETE_COMPLETE"),
        status=status,
        in_progress=status.endswith("_IN_PROGRESS"),
        failed=status.endswith("_FAILED") or "ROLLBACK" in status,
        updated_at=info.get("LastUpdatedTime") or info.get("CreationTime"),
        image=outputs.get("Image"),
        source=outputs.get("Source"),
    )


def destroy(project: str | None):
    """Delete the project's stack, its run history bucket, its image repository and its environment variables."""
    with _aws_errors():
        session = boto3.Session()
        cfn = session.client("cloudformation")
        stack = stack_name(project)
        if _stack_status(cfn, stack) is not None:
            print(f"Deleting stack {stack}...")
            _delete_stack(session, stack)
        ecr = session.client("ecr")
        try:
            ecr.delete_repository(repositoryName=stack, force=True)
            print(f"Deleted image repository {stack}.")
        except ecr.exceptions.RepositoryNotFoundException:
            pass
    deleted = SSMEnvStore(session.client("ssm"), stack).delete_all()
    if deleted:
        print(f"Deleted {deleted} environment variable{'s' if deleted != 1 else ''}.")
    print(f"Destroyed {stack}.")
