"""AWS deployment: one CloudFormation stack per project and target.

- S3 bucket: run records (runs/<run_id>.json), their output
  (logs/<run_id>.log), their attachments (attachments/<run_id>/<name>),
  heartbeats of running runs (heartbeats/<run_id>.json), an index of each
  task's unfinished runs (open/<pool>/<task>/<run_id>), the runs holding each
  task's max_active slots (slots/<pool>/<task>.json) and scheduler state.
  The target's `retention_days` and `attachment_retention_days` settings become
  lifecycle rules that expire runs/, logs/ and attachments/; nothing else expires
- Per pool: SQS queue (plus dead letter queue), ECS Fargate service, and
  autoscaling on queue depth
- Scheduler: Lambda invoked once a minute by EventBridge. It also starts a
  worker itself when it queues runs for a pool scaled to zero, since waiting
  for SQS metrics to trigger scale-out can take minutes. Each invocation also
  runs the watchdog (see _watchdog.py): it marks runs whose worker died as
  failed, drains the dead letter queues, and stops workers that outlive their runs.

Every container runs the project image with taskbird's own CLI and TASKBIRD_APP,
TASKBIRD_TARGET, TASKBIRD_STACK and TASKBIRD_BUCKET set:

- Worker (fargate service per pool): `python -m taskbird worker --pool <name>`
- Scheduler (lambda): `python -m taskbird lambda-scheduler`, one `Scheduler.tick` per invocation,
  or one run queued per enqueue event (see `scheduler_handler`)

The ECR repository lives outside the stack, because the image has to be
pushed before the stack can reference it. So do environment variables (SSM
parameters under /<stack>/), so they can be set before the first deploy;
`taskbird destroy` deletes both.

A target's settings say where its stack goes: `profile`, `region` and
`account` (a guard against deploying with the wrong credentials) pick the AWS
session, and `stack` overrides the stack's name, taskbird-<project>-<target>.
Inside a deployed container none of these apply: the container's own role and
region are the deployment's.
"""

from __future__ import annotations

import base64
import json
import math
import mimetypes
import os
import platform
import re
import sys
import threading
import time
import traceback
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import BinaryIO
from urllib.request import Request, urlopen

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from taskbird import Pool, TaskRun
from taskbird._attachments import Attachment
from taskbird._config import Target
from taskbird._images import LINUX_AMD64, LINUX_ARM64, Image, build_and_push, docker_login
from taskbird._runs import Heartbeat, run_id_floor, utcnow
from taskbird._scheduler import Scheduler, enqueue, find_task
from taskbird._source import source_fingerprint
from taskbird._watchdog import Watchdog

from .abc import (
    Backend,
    BackendError,
    Deployment,
    EnvStore,
    Message,
    PoolStatus,
    Queue,
    RunStore,
    Var,
    check_var_name,
)

# How ECS and Lambda spell each Docker platform; both run either architecture
ECS_ARCHITECTURES = {LINUX_ARM64: "ARM64", LINUX_AMD64: "X86_64"}
LAMBDA_ARCHITECTURES = {LINUX_ARM64: "arm64", LINUX_AMD64: "x86_64"}

# Claimed messages stay invisible while a heartbeat keeps extending them, so
# runs can be long but a crashed worker's message is given up on within a minute
VISIBILITY_TIMEOUT = 60
HEARTBEAT_INTERVAL = 20
# A message is received once: if its worker dies, it goes to the dead letter queue, where the
# watchdog finds it. A run lost with its worker counts as a failed attempt for retries instead
# of being run again by SQS
MAX_RECEIVES = 1
# A worker that hasn't written a heartbeat for this long is taken to be gone
STALE_HEARTBEAT = timedelta(minutes=2)
# The longest ECS task scale-in protection allows, in minutes
MAX_PROTECTION = 2880

# Runs the scheduler queued, published per pool so scaling sees them right away
METRIC_NAMESPACE = "taskbird"
QUEUED_METRIC = "Queued"

# Fargate Linux on-demand prices in us-east-1, USD per vCPU-hour and per GB-hour.
# Run costs are estimated with these in every region; most regions cost a little more.
FARGATE_PRICES = {
    "X86_64": (0.04048, 0.004445),
    "ARM64": (0.03238, 0.00356),
}
# Fargate ephemeral storage: the first 20 GB is included, the rest costs USD per GB-hour.
FREE_DISK = 20
MAX_DISK = 200
DISK_PRICE = 0.000111

MISSING_QUEUE_CODES = ("QueueDoesNotExist", "AWS.SimpleQueueService.NonExistentQueue")

RUNS_PREFIX = "runs/"
# Outside runs/, so listing runs doesn't list logs too
LOGS_PREFIX = "logs/"
ATTACHMENTS_PREFIX = "attachments/"
HEARTBEATS_PREFIX = "heartbeats/"
# The open runs index: an empty object per run, at open/<pool>/<task>/<run_id>
OPEN_PREFIX = "open/"
# Each task's max_active slots: a JSON list of the run ids holding them, at slots/<pool>/<task>.json
SLOTS_PREFIX = "slots/"
LAST_TICK_KEY = "scheduler/last_tick"
# What `retention_days` expires (`attachment_retention_days` expires ATTACHMENTS_PREFIX).
# Nothing the scheduler needs is under them
RETENTION_PREFIXES = (RUNS_PREFIX, LOGS_PREFIX)
# Parts of uploads a worker didn't finish (attachments are uploaded in parts) are billed until they're removed
INCOMPLETE_UPLOAD_DAYS = 7
CONFLICT_CODES = ("PreconditionFailed", "ConditionalRequestConflict")


class DeployError(BackendError):
    """The deployment couldn't be completed."""


# Runtime: the backend workers and the scheduler use inside AWS


class SQSQueue(Queue):
    """A pool's SQS queue."""

    def __init__(self, sqs, url: str, dlq_url: str | None = None):
        self.sqs = sqs
        self.url = url
        self.dlq_url = dlq_url
        self._heartbeats: dict[str, threading.Event] = {}

    def put(self, run: TaskRun, delay: timedelta = timedelta(0)) -> None:
        # Delayed messages aren't counted as visible or in flight, so they don't keep
        # a pool scaled out while they wait; the backlog alarm sees them once they're due
        self.sqs.send_message(
            QueueUrl=self.url, MessageBody=run.to_json(), DelaySeconds=min(900, math.ceil(delay.total_seconds()))
        )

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
        stop = self._heartbeats.pop(message.receipt, None)
        if stop is None:
            return  # acked already
        stop.set()
        self.sqs.delete_message(QueueUrl=self.url, ReceiptHandle=message.receipt)

    def abandoned(self) -> list[Message]:
        """What's in the dead letter queue: messages whose worker stopped extending them."""
        if self.dlq_url is None:
            return []
        found = []
        for _ in range(10):  # up to 100 a tick; the rest wait for the next
            response = self.sqs.receive_message(QueueUrl=self.dlq_url, MaxNumberOfMessages=10, WaitTimeSeconds=0)
            messages = response.get("Messages", [])
            found += [Message(TaskRun.from_json(m["Body"]), m["ReceiptHandle"]) for m in messages]
            if len(messages) < 10:
                break
        return found

    def discard(self, message: Message) -> None:
        self.sqs.delete_message(QueueUrl=self.dlq_url, ReceiptHandle=message.receipt)


class S3RunStore(RunStore):
    """Run records as one JSON object per run."""

    def __init__(self, s3, bucket: str):
        self.s3 = s3
        self.bucket = bucket

    def put(self, run: TaskRun, **condition) -> None:
        # Conditional puts are updates, of runs that are in the index already
        if not condition and not run.over:
            self.s3.put_object(Bucket=self.bucket, Key=self._open_key(run.pool, run.task, run.run_id), Body=b"")
        self.s3.put_object(
            Bucket=self.bucket,
            Key=f"{RUNS_PREFIX}{run.run_id}.json",
            Body=run.to_json().encode(),
            ContentType="application/json",
            **condition,
        )

    def get(self, run_id: str) -> TaskRun | None:
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=f"{RUNS_PREFIX}{run_id}.json")
        except self.s3.exceptions.NoSuchKey:
            return None
        return TaskRun.from_json(response["Body"].read().decode())

    def update(self, run_id: str, change) -> tuple[TaskRun | None, bool]:
        # A conditional write on the record's ETag: if another writer got there first, read it again
        for _ in range(10):
            try:
                response = self.s3.get_object(Bucket=self.bucket, Key=f"{RUNS_PREFIX}{run_id}.json")
            except self.s3.exceptions.NoSuchKey:
                return None, False
            run = TaskRun.from_json(response["Body"].read().decode())
            changed = change(run)
            if changed is None:
                return run, False
            try:
                self.put(changed, IfMatch=response["ETag"])
            except ClientError as e:
                if e.response["Error"]["Code"] in CONFLICT_CODES:
                    continue
                raise
            if changed.over:
                self.close(changed.pool, changed.task, changed.run_id)
            return changed, True
        raise BackendError(f"Couldn't update run {run_id}: it kept changing while being updated.")

    def _open_key(self, pool: str, task: str, run_id: str) -> str:
        return f"{OPEN_PREFIX}{pool}/{task}/{run_id}"

    def open_ids(self, pool: str, task: str) -> list[str]:
        prefix = f"{OPEN_PREFIX}{pool}/{task}/"
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return [obj["Key"].removeprefix(prefix) for page in pages for obj in page.get("Contents", [])]

    def close(self, pool: str, task: str, run_id: str) -> None:
        self.s3.delete_object(Bucket=self.bucket, Key=self._open_key(pool, task, run_id))

    def update_slots(self, pool: str, task: str, change) -> list[str]:
        key = f"{SLOTS_PREFIX}{pool}/{task}.json"
        # Conditional on the ETag, or on there being no record yet, like run records
        for _ in range(10):
            try:
                response = self.s3.get_object(Bucket=self.bucket, Key=key)
            except self.s3.exceptions.NoSuchKey:
                holders, condition = [], {"IfNoneMatch": "*"}
            else:
                holders, condition = json.loads(response["Body"].read()), {"IfMatch": response["ETag"]}
            changed = change(holders)
            if changed is None:
                return holders
            try:
                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=json.dumps(changed).encode(),
                    ContentType="application/json",
                    **condition,
                )
            except ClientError as e:
                if e.response["Error"]["Code"] in CONFLICT_CODES:
                    continue
                raise
            return changed
        raise BackendError(f"Couldn't update {pool}.{task}'s slots: they kept changing while being updated.")

    def put_heartbeat(self, heartbeat: Heartbeat) -> None:
        self.s3.put_object(
            Bucket=self.bucket,
            Key=f"{HEARTBEATS_PREFIX}{heartbeat.run_id}.json",
            Body=heartbeat.to_json().encode(),
            ContentType="application/json",
        )

    def delete_heartbeat(self, run_id: str) -> None:
        self.s3.delete_object(Bucket=self.bucket, Key=f"{HEARTBEATS_PREFIX}{run_id}.json")

    def heartbeats(self) -> list[Heartbeat]:
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=HEARTBEATS_PREFIX)
        found = []
        for key in (obj["Key"] for page in pages for obj in page.get("Contents", [])):
            try:
                response = self.s3.get_object(Bucket=self.bucket, Key=key)
            except self.s3.exceptions.NoSuchKey:
                continue  # the run ended meanwhile
            found.append(Heartbeat.from_json(response["Body"].read().decode()))
        return found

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

    def list_ids(self, since: datetime, until: datetime | None = None) -> list[str]:
        # Keys list in ascending order and run ids sort by creation time, so
        # StartAfter skips straight to `since` instead of listing all history,
        # and listing stops at `until` rather than going on to the present
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=RUNS_PREFIX, StartAfter=RUNS_PREFIX + run_id_floor(since)
        )
        ceiling = None if until is None else run_id_floor(until)
        ids = []
        for page in pages:
            for obj in page.get("Contents", []):
                run_id = obj["Key"].removeprefix(RUNS_PREFIX).removesuffix(".json")
                if ceiling is not None and run_id >= ceiling:
                    return ids
                ids.append(run_id)
        return ids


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
    """SQS queue per pool, run records in S3.

    A worker is its ECS task, by ARN: the watchdog asks ECS why a worker
    stopped, and stops workers with it.
    """

    heartbeat_interval = HEARTBEAT_INTERVAL

    def __init__(self, stack: str, bucket: str, session: boto3.Session | None = None):
        self.stack = stack
        self.bucket = bucket
        session = session or boto3.Session()
        self.s3 = session.client("s3")
        self.sqs = session.client("sqs")
        self.ecs = session.client("ecs")
        self.cloudwatch = session.client("cloudwatch")
        self._run_store = S3RunStore(self.s3, bucket)
        self._queues: dict[str, SQSQueue] = {}
        self._worker_id: str | None = None

    @classmethod
    def from_env(cls) -> AWSBackend:
        """The backend a deployed container is configured for."""
        return cls(os.environ["TASKBIRD_STACK"], os.environ["TASKBIRD_BUCKET"])

    @classmethod
    def for_target(cls, project: str | None, target: Target) -> AWSBackend:
        """The backend of a project's deployment to `target`: the container's own inside it, else looked up."""
        # Deployed containers are told their stack
        if "TASKBIRD_STACK" in os.environ:
            return cls.from_env()
        stack = target_stack(project, target)
        with _aws_errors():
            session = target_session(target)
            try:
                outputs = session.client("cloudformation").describe_stacks(StackName=stack)
            except ClientError as e:
                if "does not exist" in str(e):
                    raise DeployError(
                        f"{stack} isn't deployed. Run `taskbird --target {target.name} deploy` first."
                    ) from None
                raise
        bucket = next(
            output["OutputValue"]
            for output in outputs["Stacks"][0].get("Outputs", [])
            if output["OutputKey"] == "Bucket"
        )
        return cls(stack, bucket, session)

    def queue(self, pool_name: str) -> Queue:
        # Cached: a warm Lambda serves many ticks from one process
        if pool_name not in self._queues:
            try:
                url = self.sqs.get_queue_url(QueueName=queue_name(self.stack, pool_name))
            except ClientError as e:
                # SQS reports either code, depending on the protocol botocore speaks
                if e.response["Error"]["Code"] not in MISSING_QUEUE_CODES:
                    raise
                raise DeployError(f"Pool {pool_name!r} isn't deployed yet. Deploy again to add it.") from None
            # Its dead letter queue's URL follows from its own: they differ only in name
            self._queues[pool_name] = SQSQueue(self.sqs, url["QueueUrl"], url["QueueUrl"] + "-dlq")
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

    def leave_running(self) -> None:
        if (agent := os.environ.get("ECS_AGENT_URI")) is not None:
            _set_task_protection(agent, False)

    def worker_id(self) -> str:
        if self._worker_id is None:
            self._worker_id = _ecs_task_arn() or super().worker_id()
        return self._worker_id

    def worker_gone(self, heartbeat: Heartbeat, now: datetime) -> str | None:
        if now - heartbeat.beat_at <= STALE_HEARTBEAT:
            return None
        silent = f"it stopped sending heartbeats at {heartbeat.beat_at:%H:%M:%S} UTC"
        if not heartbeat.worker.startswith("arn:"):
            return silent
        try:
            tasks = self.ecs.describe_tasks(cluster=self.stack, tasks=[heartbeat.worker])["tasks"]
        except (BotoCoreError, ClientError) as e:
            print(f"Couldn't look up worker {heartbeat.worker}: {e}", file=sys.stderr)
            return silent
        if not tasks or tasks[0]["lastStatus"] != "STOPPED":
            # Still running but silent: stuck, e.g. in native code that never releases the GIL
            return silent
        return _stopped_reason(tasks[0]) or silent

    def stop_worker(self, worker: str, reason: str) -> None:
        if not worker.startswith("arn:"):
            return
        try:
            self.ecs.stop_task(cluster=self.stack, task=worker, reason=f"taskbird: {reason}"[:1024])
        except (BotoCoreError, ClientError) as e:
            print(f"Couldn't stop worker {worker}: {e}", file=sys.stderr)
            return
        print(f"Stopped worker {worker}: {reason}")

    def pool_status(self, pools: list[Pool]) -> dict[str, PoolStatus]:
        names = [pool.pool_name for pool in pools]
        services = {}
        with _aws_errors():
            for i in range(0, len(names), 10):  # describe_services takes at most 10
                found = self.ecs.describe_services(cluster=self.stack, services=names[i : i + 10])
                services.update({s["serviceName"]: s for s in found["services"] if s["status"] == "ACTIVE"})
            region = self.ecs.meta.region_name
            statuses = {}
            for name, service in services.items():
                try:
                    queue = self.queue(name)
                except DeployError:
                    continue  # the service exists but its queue doesn't: mid deploy
                attributes = self.sqs.get_queue_attributes(
                    QueueUrl=queue.url,
                    AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
                )["Attributes"]
                statuses[name] = PoolStatus(
                    queued=int(attributes["ApproximateNumberOfMessages"]),
                    in_progress=int(attributes["ApproximateNumberOfMessagesNotVisible"]),
                    workers=service["runningCount"],
                    desired_workers=service["desiredCount"],
                    metrics_url=(
                        f"https://{region}.console.aws.amazon.com/ecs/v2/clusters/{self.stack}"
                        f"/services/{name}/health?region={region}"
                    ),
                )
        return statuses

    def hourly_price(self, pool: Pool) -> float | None:
        # Only a worker knows its own architecture (the image's), and only in Fargate is it priced so
        if "ECS_AGENT_URI" not in os.environ:
            return None
        arch = "ARM64" if platform.machine().lower() in ("aarch64", "arm64") else "X86_64"
        return fargate_price(pool.cpu, pool.memory, arch, pool.disk)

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


def fargate_price(cpu: float, memory: float, arch: str, disk: int = FREE_DISK) -> float:
    """Estimated USD per hour for a Fargate task with `cpu` vCPUs, `memory` GB and `disk` GB of storage."""
    per_cpu, per_gb = FARGATE_PRICES[arch]
    return cpu * per_cpu + memory * per_gb + max(0, disk - FREE_DISK) * DISK_PRICE


def _ecs_task_arn() -> str | None:
    """This container's ECS task ARN, from the task metadata endpoint; None outside ECS."""
    uri = os.environ.get("ECS_CONTAINER_METADATA_URI_V4")
    if uri is None:
        return None
    try:
        with urlopen(f"{uri}/task", timeout=5) as response:
            return json.load(response)["TaskARN"]
    except (OSError, KeyError, ValueError) as e:
        print(f"Couldn't read the ECS task metadata: {e}", file=sys.stderr)
        return None


def _stopped_reason(task: dict) -> str | None:
    """Why a stopped ECS task stopped, e.g. "OutOfMemoryError: Container killed due to memory usage"."""
    for container in task.get("containers", []):
        if container.get("reason"):
            return container["reason"]
        if container.get("exitCode") not in (None, 0):
            return f"its container exited with exit code {container['exitCode']}"
    return task.get("stoppedReason")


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
    serve_lambda(scheduler_handler(backend, pools))


def scheduler_handler(backend: Backend, pools: list[Pool]) -> Callable[[dict], dict]:
    """The scheduler Lambda's handler.

    An enqueue event, `{"taskbird": "enqueue", "task": "<pool>.<task>", "inputs": {...}}`, queues
    one run: it's how other AWS services, such as EventBridge rules, start tasks. Any other event
    (EventBridge's every-minute tick) runs one scheduler tick and one watchdog tick; with the
    target's `schedules` off, only the watchdog's.
    """
    watchdog = Watchdog(backend, [pool.pool_name for pool in pools])
    schedules = os.environ.get("TASKBIRD_SCHEDULES", "1") == "1"

    def handler(event):
        if isinstance(event, dict) and "taskbird" in event:
            return handle_enqueue(event)
        now = utcnow()
        # Whatever the scheduler does: it's how lost runs are found
        try:
            watchdog.tick(now)
        except Exception:  # noqa: BLE001
            # e.g. S3 unreachable; scheduling still goes ahead, and the next tick tries again
            traceback.print_exc()
        last_tick = backend.claim_tick(now) if schedules else None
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

    def handle_enqueue(event: dict) -> dict:
        # Raises on a bad event, so the invocation fails and its caller can retry or dead-letter it
        if event["taskbird"] != "enqueue" or set(event) - {"taskbird", "task", "inputs"}:
            raise ValueError(f"Expected {{'taskbird': 'enqueue', 'task': ..., 'inputs': ...}}, got {event!r}.")
        pool, task = find_task(pools, event["task"])
        run = enqueue(backend, pool, task.name, inputs=event.get("inputs"))
        print(f"Queued {run.pool}/{run.task} as {run.run_id}")
        return {"queued": [run.run_id]}

    return handler


# Deployment


# Every setting an aws target takes; anything else is most likely a typo
SETTINGS = {
    "profile": str,
    "region": str,
    "account": str,
    "stack": str,
    "schedules": bool,
    "subnets": list,
    "assign_public_ip": bool,
    "policies": list,
    "statements": list,
    "pools": dict,
    "retention_days": int,
    "attachment_retention_days": int,
}


def _days(target: Target, key: str) -> int | None:
    value = target.settings.get(key)
    if value is None:
        return None
    # bool is an int too
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise DeployError(f"`{key}` for target {target.name!r} must be a whole number of days, at least 1.")
    return value


def retention_days(target: Target) -> tuple[int | None, int | None]:
    """How many days run records and logs are kept, then attachments; None to keep them forever.

    Attachments are kept as long as their runs unless `attachment_retention_days` says otherwise.
    """
    runs, attachments = _days(target, "retention_days"), _days(target, "attachment_retention_days")
    if attachments is None:
        return runs, runs
    if runs is not None and attachments > runs:
        raise DeployError(
            f"`attachment_retention_days` for target {target.name!r} can't be more than `retention_days`:"
            " attachments can't be found once their run is gone."
        )
    return runs, attachments


def check_settings(target: Target):
    """DeployError if the target's settings have unknown keys or values of the wrong type."""
    where = f"[tool.taskbird.targets.{target.name}]"
    unknown = sorted(set(target.settings) - set(SETTINGS))
    if unknown:
        raise DeployError(f"Unknown settings for target {target.name!r}: {', '.join(unknown)}. See {where}.")
    for key, kind in SETTINGS.items():
        if key in target.settings and not isinstance(target.settings[key], kind):
            hint = " (quote it: account IDs can start with 0)" if key == "account" else ""
            article = "an" if kind.__name__[0] in "aeiou" else "a"
            raise DeployError(f"`{key}` for target {target.name!r} must be {article} {kind.__name__}{hint}.")
    retention_days(target)


def target_session(target: Target) -> boto3.Session:
    """A session for the target's profile and region, checked against its account if it names one."""
    check_settings(target)
    session = boto3.Session(profile_name=target.settings.get("profile"), region_name=target.settings.get("region"))
    expected = target.settings.get("account")
    if expected is not None:
        actual = session.client("sts").get_caller_identity()["Account"]
        if actual != expected:
            raise DeployError(
                f"Target {target.name!r} is in account {expected}, but your AWS credentials are for {actual}."
                " Check AWS_PROFILE, or set `profile` for the target."
            )
    return session


def stack_name(project: str | None) -> str:
    """The CloudFormation stack (and ECR repository) name for a project, before the target's suffix."""
    if project is None:
        raise DeployError("Deploying needs a project name: set a [project] name in pyproject.toml.")
    return "taskbird-" + re.sub(r"[^a-z0-9]+", "-", project.lower()).strip("-")


def target_stack(project: str | None, target: Target) -> str:
    """The stack a project deploys to for `target`: its `stack` setting, else taskbird-<project>-<target>."""
    return target.settings.get("stack") or f"{stack_name(project)}-{target.name}"


def describe_destination(project: str | None, target: Target) -> str:
    """Where `target` deploys, e.g. 'taskbird-demo-prod in account 111122223333, us-east-1'."""
    stack = target_stack(project, target)
    with _aws_errors():
        session = target_session(target)
        account = session.client("sts").get_caller_identity()["Account"]
    return f"{stack} in account {account}, {session.region_name}"


def env_store(project: str | None, target: Target) -> SSMEnvStore:
    """The target's environment variables: the container's own deployment's inside it."""
    if "TASKBIRD_STACK" in os.environ:
        return SSMEnvStore(boto3.client("ssm"), os.environ["TASKBIRD_STACK"])
    stack = target_stack(project, target)
    with _aws_errors():
        return SSMEnvStore(target_session(target).client("ssm"), stack)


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


@dataclass(frozen=True)
class Permissions:
    """What a pool's workers may do beyond running taskbird: managed policy ARNs and inline IAM statements."""

    policies: list[str] = field(default_factory=list)
    statements: list[dict] = field(default_factory=list)


def _permissions_entry(config: dict, where: str) -> Permissions:
    policies = config.get("policies", [])
    if not isinstance(policies, list) or not all(isinstance(arn, str) for arn in policies):
        raise DeployError(f"`policies` under {where} must be a list of IAM policy ARNs.")
    statements = config.get("statements", [])
    if not isinstance(statements, list) or not all(isinstance(s, dict) for s in statements):
        raise DeployError(f"`statements` under {where} must be a list of IAM policy statements.")
    return Permissions(policies, statements)


def find_permissions(config: dict, pools: list[Pool]) -> dict[str, Permissions]:
    """Each pool's permissions: those under [tool.taskbird.aws], plus its own under [tool.taskbird.aws.pools.<name>]."""
    shared = _permissions_entry(config, "[tool.taskbird.aws]")
    pool_configs = config.get("pools", {})
    if not isinstance(pool_configs, dict) or not all(isinstance(c, dict) for c in pool_configs.values()):
        raise DeployError("[tool.taskbird.aws.pools] must hold one table per pool, e.g. [tool.taskbird.aws.pools.etl].")
    names = {pool.pool_name for pool in pools}
    unknown = sorted(set(pool_configs) - names)
    if unknown:
        # Most likely a typo, which would otherwise grant nothing without a word
        raise DeployError(f"[tool.taskbird.aws.pools] names pools the app doesn't define: {', '.join(unknown)}.")
    permissions = {}
    for name in (pool.pool_name for pool in pools):
        own = _permissions_entry(pool_configs.get(name, {}), f"[tool.taskbird.aws.pools.{name}]")
        permissions[name] = Permissions(
            # IAM rejects a policy attached twice
            list(dict.fromkeys(shared.policies + own.policies)),
            shared.statements + own.statements,
        )
    return permissions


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


def _enqueue_statements(stack: str, pools: list[Pool]) -> list[dict]:
    """What a worker needs to queue and wake runs in `pools`, for run_after and enqueue().

    Every worker can queue runs in every pool: they only run tasks already
    deployed, each with its own pool's permissions.
    """
    return [
        {
            "Effect": "Allow",
            "Action": ["sqs:GetQueueUrl", "sqs:SendMessage"],
            "Resource": [{"Fn::GetAtt": [f"{logical_id(pool.pool_name)}Queue", "Arn"]} for pool in pools],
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
                    f"arn:${{AWS::Partition}}:ecs:${{AWS::Region}}:${{AWS::AccountId}}:service/{stack}/{pool.pool_name}"
                )
                for pool in pools
            ],
        },
    ]


def _pool_resources(
    stack: str,
    pool: Pool,
    image: Image,
    network: Network,
    env: dict,
    pools: list[Pool],
    permissions: Permissions,
) -> dict:
    """A pool's queue, workers and scaling. `pools` are every pool, which its tasks can queue runs in."""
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
                **({"ManagedPolicyArns": permissions.policies} if permissions.policies else {}),
                "Policies": [
                    _policy(
                        "taskbird-worker",
                        [
                            *_bucket_statements("s3:GetObject", "s3:PutObject", "s3:DeleteObject"),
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
                            *_enqueue_statements(stack, pools),
                        ],
                    ),
                    # Kept apart from taskbird's own so an invalid statement is easy to trace
                    *([_policy("taskbird-user", permissions.statements)] if permissions.statements else []),
                ],
            },
        },
        f"{id_}TaskDefinition": {
            "Type": "AWS::ECS::TaskDefinition",
            "Properties": {
                "Family": queue,
                "Cpu": str(round(pool.cpu * 1024)),
                "Memory": str(round(pool.memory * 1024)),
                # Left out at the default, so pools that don't set it keep their task definitions
                **({"EphemeralStorage": {"SizeInGiB": pool.disk}} if pool.disk > FREE_DISK else {}),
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
                        "Command": ["python", "-m", "taskbird", "worker", "--pool", pool.pool_name],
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
    permissions: dict[str, Permissions] | None = None,
    *,
    target: str,
    schedules: bool = True,
    retention: int | None = None,
    attachment_retention: int | None = None,
) -> dict:
    """The CloudFormation template for a project.

    `permissions` maps pool names to what their workers may do. Without
    `schedules`, the scheduler never runs, so tasks only run when queued by hand,
    by run_after or by enqueue(). `retention` and `attachment_retention` are how
    many days to keep run records and logs, and attachments; None keeps them forever.
    """
    if len(f"{stack}-scheduler") > 64:
        raise DeployError(
            f"The stack name {stack!r} is too long: at most 54 characters. Set a shorter `stack` for the target."
        )
    ids = [logical_id(pool.pool_name) for pool in pools]
    if len(set(ids)) != len(ids):
        raise DeployError("Pool names must stay distinct ignoring '-' and '_'.")
    for pool in pools:
        if len(queue_name(stack, pool.pool_name)) > 76:  # room for the "-dlq" suffix
            raise DeployError(f"Pool name {pool.pool_name!r} is too long for project {stack!r}.")
        if not (isinstance(pool.disk, int) and 0 < pool.disk <= MAX_DISK):
            raise DeployError(
                f"Pool {pool.pool_name!r} asks for disk={pool.disk!r}: Fargate gives workers a whole number of GB, "
                f"at most {MAX_DISK}. For more, keep files in S3."
            )

    env = {
        "TASKBIRD_APP": app,
        "TASKBIRD_TARGET": target,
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
                },
                "LifecycleConfiguration": {"Rules": _lifecycle_rules(retention, attachment_retention)},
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
                            *_bucket_statements("s3:GetObject", "s3:PutObject", "s3:DeleteObject"),
                            {
                                "Effect": "Allow",
                                "Action": ["sqs:GetQueueUrl", "sqs:SendMessage"],
                                "Resource": [{"Fn::GetAtt": [f"{id_}Queue", "Arn"]} for id_ in ids],
                            },
                            {
                                # The watchdog drains dead letter queues
                                "Effect": "Allow",
                                "Action": ["sqs:ReceiveMessage", "sqs:DeleteMessage"],
                                "Resource": [{"Fn::GetAtt": [f"{id_}DeadLetterQueue", "Arn"]} for id_ in ids],
                            },
                            {
                                # And asks ECS why a worker stopped, or stops one stuck on a run that's over
                                "Effect": "Allow",
                                "Action": ["ecs:DescribeTasks", "ecs:StopTask"],
                                "Resource": _sub(
                                    "arn:${AWS::Partition}:ecs:${AWS::Region}:${AWS::AccountId}:task/${Cluster}/*"
                                ),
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
                "Environment": {"Variables": env | {"TASKBIRD_SCHEDULES": "1" if schedules else "0"}},
                "LoggingConfig": {"LogGroup": {"Ref": "SchedulerLogGroup"}},
            },
        },
        "SchedulerRule": {
            "Type": "AWS::Events::Rule",
            "Properties": {
                "ScheduleExpression": "rate(1 minute)",
                # Even without schedules: the watchdog runs on every invocation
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
        # The account's own EventBridge rules can queue runs with enqueue events
        "EnqueuePermission": {
            "Type": "AWS::Lambda::Permission",
            "Properties": {
                "Action": "lambda:InvokeFunction",
                "FunctionName": {"Ref": "SchedulerFunction"},
                "Principal": "events.amazonaws.com",
                "SourceAccount": {"Ref": "AWS::AccountId"},
            },
        },
    }
    for pool in pools:
        pool_permissions = (permissions or {}).get(pool.pool_name, Permissions())
        resources |= _pool_resources(stack, pool, image, network, env, pools, pool_permissions)
    return {
        "AWSTemplateFormatVersion": "2010-09-09",
        "Description": f"taskbird deployment of {stack}",
        "Resources": resources,
        "Outputs": {
            "Bucket": {"Value": {"Ref": "Bucket"}},
            # Invoke with an enqueue event to queue a run from elsewhere in AWS
            "EnqueueFunctionArn": {"Value": {"Fn::GetAtt": ["SchedulerFunction", "Arn"]}},
            # Read back by `taskbird ui` to show what's deployed
            "Image": {"Value": image.uri},
            **({"Source": {"Value": source}} if source else {}),
        },
    }


def _lifecycle_rules(retention: int | None, attachment_retention: int | None) -> list[dict]:
    """S3 lifecycle rules for the bucket. S3 deletes what they expire, at no cost, usually within a day of it expiring.

    An object's age counts from when it was last written: for a run record, its
    last change of status, so usually when the run finished.
    """
    rules = [
        {
            "Id": "abort-incomplete-uploads",
            "Status": "Enabled",
            "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": INCOMPLETE_UPLOAD_DAYS},
        }
    ]
    expiring = [(prefix, retention) for prefix in RETENTION_PREFIXES]
    expiring.append((ATTACHMENTS_PREFIX, attachment_retention))
    for prefix, days in expiring:
        if days is not None:
            rules.append(
                {
                    "Id": f"expire-{prefix.rstrip('/')}",
                    "Status": "Enabled",
                    "Prefix": prefix,
                    "ExpirationInDays": days,
                }
            )
    return rules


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


def deploy(root: Path, project: str | None, target: Target, app: str, pools: list[Pool]):
    """Build and push the project image, then create or update the target's stack."""
    if not pools:
        raise DeployError(f"App {app!r} defines no pools.")
    config = target.settings
    check_settings(target)
    permissions = find_permissions(config, pools)  # before the slow image build
    retention, attachment_retention = retention_days(target)
    stack = target_stack(project, target)
    with _aws_errors():
        session = target_session(target)
        print(f"Deploying target {target.name!r} to {describe_destination(project, target)}.")
        image = push_image(session.client("ecr"), root, stack)
        network = find_network(session.client("ec2"), config)
        template = build_template(
            stack,
            app,
            pools,
            image,
            network,
            source_fingerprint(root),
            permissions,
            target=target.name,
            schedules=config.get("schedules", True),
            retention=retention,
            attachment_retention=attachment_retention,
        )
        apply_stack(session, stack, template)
    print(f"Deployed {stack} ({image.uri}).")


def deployment(project: str | None, target: Target) -> Deployment:
    """The target's stack as CloudFormation reports it."""
    stack = target_stack(project, target)
    with _aws_errors():
        try:
            info = target_session(target).client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]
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


def destroy(project: str | None, target: Target):
    """Delete the target's stack, its run history bucket, its image repository and its environment variables."""
    stack = target_stack(project, target)
    with _aws_errors():
        session = target_session(target)
        cfn = session.client("cloudformation")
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
