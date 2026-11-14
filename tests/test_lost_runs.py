"""Runs whose worker died: the watchdog finds them, marks them failed, and has a worker settle them."""

import io
import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import timedelta

import pytest
from botocore.exceptions import ClientError

import taskbird
from taskbird import Status, _env
from taskbird._backend.abc import Backend
from taskbird._backend.aws import AWSBackend, Network, S3RunStore, SQSQueue, _stopped_reason, build_template
from taskbird._backend.local import FileEnvStore
from taskbird._images import LINUX_ARM64, Image
from taskbird._runs import Heartbeat, TaskRun, utcnow
from taskbird._scheduler import enqueue
from taskbird._watchdog import Watchdog
from taskbird._worker import Worker


@pytest.fixture(autouse=True)
def clean_environ(monkeypatch):
    """Workers set variables in os.environ; each test starts and ends without them."""
    monkeypatch.setattr(os, "environ", os.environ.copy())
    _env._shadowed.clear()
    yield
    _env.reset()


@pytest.fixture
def dead_pid():
    """The id of a process that has exited."""
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid


def die_mid_run(backend, run: TaskRun, pid: int) -> TaskRun:
    """What a worker process leaves behind when it's killed mid-run: its claimed message, heartbeat and record."""
    queue = backend.queue(run.pool)
    message = queue.get(timeout=0)
    # Claimed under the dead process's id, as that worker would have
    os.rename(message.receipt, queue.claimed / f"{run.run_id}.{pid}.json")
    started = run.started()
    backend.run_store.put(started)
    backend.run_store.put_heartbeat(Heartbeat(run.run_id, run.pool, str(pid), utcnow()))
    backend.run_store.put_log(run.run_id, "loading a big file\n")
    return started


def test_killed_worker_marks_run_failed_and_handler_runs_once_with_env(pools, backend, dead_pid, tmp_path):
    env = FileEnvStore(tmp_path / "env.json")
    env.put("SLACK_WEBHOOK_URL", "https://hooks.example/abc", secret=True)
    seen = []
    pool = taskbird.Pool(
        "etl", failure_handler=lambda run: seen.append((run.run_id, os.environ.get("SLACK_WEBHOOK_URL")))
    )

    @pool.task()
    def ingest(): ...

    run = die_mid_run(backend, enqueue(backend, pool, "ingest"), dead_pid)
    watchdog = Watchdog(backend, ["etl"])
    # `taskbird start` tells the watchdog how its worker exited
    watchdog.exits[str(dead_pid)] = "its process was killed by SIGKILL"
    watchdog.tick()
    watchdog.tick()  # finding it again changes nothing

    lost = backend.run_store.get(run.run_id)
    assert lost.status is Status.FAILED
    assert lost.error == (
        "The worker running this task stopped: its process was killed by SIGKILL."
        " It most likely ran out of memory; try giving its pool more `memory`."
    )
    assert backend.run_store.get_log(run.run_id) == f"loading a big file\ntaskbird: {lost.error}\n"
    assert backend.run_store.heartbeats() == []
    # Its claimed message is gone, and a settle message is queued in its place
    assert list(backend.queue("etl").claimed.iterdir()) == []

    worker = Worker(backend, pool, pools, env=env)
    for _ in range(3):
        worker.poll(timeout=0)

    assert seen == [(run.run_id, "https://hooks.example/abc")]
    assert backend.run_store.get(run.run_id).settled


def test_lost_run_counts_as_an_attempt(pools, backend, dead_pid, all_runs):
    pool = taskbird.Pool("etl")

    @pool.task(retries=1, retry_delay=timedelta(0))
    def ingest(): ...

    die_mid_run(backend, enqueue(backend, pool, "ingest"), dead_pid)
    Watchdog(backend, ["etl"]).tick()
    worker = Worker(backend, pool, pools)
    for _ in range(3):
        worker.poll(timeout=0)

    assert [(run.attempt, run.status) for run in all_runs()] == [(1, Status.FAILED), (2, Status.SUCCEEDED)]


def test_live_worker_is_left_alone(pools, backend):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    run = die_mid_run(backend, enqueue(backend, pool, "ingest"), os.getpid())
    Watchdog(backend, ["etl"]).tick()

    assert backend.run_store.get(run.run_id).status is Status.RUNNING
    assert len(backend.run_store.heartbeats()) == 1


def test_never_started_run_is_queued_again(pools, backend, dead_pid, all_runs):
    """A worker that died after claiming a message, before starting its run."""
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    queued = enqueue(backend, pool, "ingest")
    queue = backend.queue("etl")
    message = queue.get(timeout=0)
    os.rename(message.receipt, queue.claimed / f"{queued.run_id}.{dead_pid}.json")

    Watchdog(backend, ["etl"]).tick()
    Worker(backend, pool, pools).poll(timeout=0)

    [run] = all_runs()
    assert run.status is Status.SUCCEEDED


def test_finished_but_unsettled_run_is_settled(pools, backend, dead_pid, all_runs):
    """A worker that died after recording its run's success, before queueing what runs after it."""
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    @pool.task(run_after=ingest)
    def report(): ...

    run = die_mid_run(backend, enqueue(backend, pool, "ingest"), dead_pid)
    backend.run_store.put(run.succeeded())
    backend.run_store.delete_heartbeat(run.run_id)

    Watchdog(backend, ["etl"]).tick()
    worker = Worker(backend, pool, pools)
    for _ in range(3):
        worker.poll(timeout=0)

    assert [(r.task, r.status) for r in all_runs()] == [("ingest", Status.SUCCEEDED), ("report", Status.SUCCEEDED)]


def test_duplicate_settle_messages_call_handler_once(pools, backend):
    seen = []
    pool = taskbird.Pool("etl", failure_handler=seen.append)

    @pool.task()
    def ingest(): ...

    run = enqueue(backend, pool, "ingest")
    backend.queue("etl").get(timeout=0)
    failed = run.started().failed("The worker running this task stopped")
    backend.run_store.put(failed)
    for _ in range(3):
        backend.queue("etl").put(failed)
    worker = Worker(backend, pool, pools)
    for _ in range(3):
        worker.poll(timeout=0)

    assert [r.run_id for r in seen] == [run.run_id]


class StopRecorder(Backend):
    """A local backend whose workers are always running, that records which it's asked to stop."""

    def __init__(self, local):
        self.local = local
        self.stopped = []
        self.heartbeat_interval = local.heartbeat_interval

    def queue(self, pool_name):
        return self.local.queue(pool_name)

    @property
    def run_store(self):
        return self.local.run_store

    def worker_gone(self, heartbeat, now):
        return None

    def stop_worker(self, worker, reason):
        self.stopped.append((worker, reason))


def test_stuck_worker_past_its_deadline_is_stopped(pools, backend):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    run = enqueue(backend, pool, "ingest").started()
    backend.run_store.put(run)
    deadline = run.started_at + timedelta(minutes=30)
    backend.run_store.put_heartbeat(Heartbeat(run.run_id, "etl", "worker-1", utcnow(), deadline))
    recorder = StopRecorder(backend)
    watchdog = Watchdog(recorder, ["etl"])

    watchdog.tick(deadline)  # within the worker's own chance to stop it
    assert backend.run_store.get(run.run_id).status is Status.RUNNING

    watchdog.tick(deadline + timedelta(minutes=1))
    timed_out = backend.run_store.get(run.run_id)
    assert (timed_out.status, timed_out.error) == (Status.FAILED, "Timed out after 30m")
    assert recorder.stopped == [("worker-1", f"its run {run.run_id} timed out")]


def test_worker_still_running_a_cancelled_run_is_stopped(pools, backend):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    run = enqueue(backend, pool, "ingest").started().cancelled()
    backend.run_store.put(run)
    backend.run_store.put_heartbeat(Heartbeat(run.run_id, "etl", "worker-1", utcnow()))
    recorder = StopRecorder(backend)
    watchdog = Watchdog(recorder, ["etl"])

    watchdog.tick(run.finished_at + timedelta(seconds=1))  # a healthy worker is stopping it right now
    assert recorder.stopped == []

    watchdog.tick(run.finished_at + timedelta(minutes=1))
    assert recorder.stopped == [("worker-1", f"its run {run.run_id} is cancelled")]
    assert backend.run_store.heartbeats() == []


# AWS


class FakeSQS:
    """A main queue and its dead letter queue, holding message bodies."""

    def __init__(self):
        self.queues = {"main": [], "main-dlq": []}
        self.receipts = 0

    def send_message(self, QueueUrl, MessageBody, DelaySeconds=0):
        self.queues[QueueUrl].append(MessageBody)

    def receive_message(self, QueueUrl, MaxNumberOfMessages, WaitTimeSeconds):
        bodies = self.queues[QueueUrl][:MaxNumberOfMessages]
        return {"Messages": [{"Body": body, "ReceiptHandle": f"{QueueUrl}|{body}"} for body in bodies]}

    def delete_message(self, QueueUrl, ReceiptHandle):
        self.queues[QueueUrl].remove(ReceiptHandle.split("|", 1)[1])


class SQSBackend(Backend):
    """Local run records, with an SQS queue for every pool."""

    def __init__(self, local, sqs):
        self.local = local
        self.sqs_queue = SQSQueue(sqs, "main", "main-dlq")

    def queue(self, pool_name):
        return self.sqs_queue

    @property
    def run_store(self):
        return self.local.run_store

    def worker_gone(self, heartbeat, now):
        return "OutOfMemoryError: Container killed due to memory usage"


def test_dead_letter_queue_drain(pools, backend):
    sqs = FakeSQS()
    aws = SQSBackend(backend, sqs)
    store = backend.run_store
    queued, running, unsettled, done = (TaskRun.new("etl", "ingest", utcnow()) for _ in range(4))
    store.put(queued)
    store.put(running.started())
    store.put(unsettled.started().failed("boom"))
    store.put(done.started().succeeded())
    store.update(done.run_id, lambda r: replace(r, settled=True))
    sqs.queues["main-dlq"] = [run.to_json() for run in (queued, running, unsettled, done)]

    Watchdog(aws, ["etl"]).tick()

    assert sqs.queues["main-dlq"] == []
    lost = store.get(running.run_id)
    assert lost.status is Status.FAILED
    assert lost.error.startswith("The worker running this task stopped: it stopped responding.")
    # Back on the queue: the run that never started, and the two that need settling
    assert sorted(json.loads(body)["run_id"] for body in sqs.queues["main"]) == sorted(
        [queued.run_id, running.run_id, unsettled.run_id]
    )


def test_dead_letter_message_of_a_live_worker_leaves_its_run(pools, backend):
    """SQS gave up on the message (e.g. its visibility wasn't extended in time), but the worker is still beating."""
    sqs = FakeSQS()
    aws = SQSBackend(backend, sqs)
    aws.worker_gone = lambda heartbeat, now: None
    run = TaskRun.new("etl", "ingest", utcnow())
    backend.run_store.put(run.started())
    backend.run_store.put_heartbeat(Heartbeat(run.run_id, "etl", "arn:aws:ecs:task/1", utcnow()))
    sqs.queues["main-dlq"] = [run.to_json()]

    Watchdog(aws, ["etl"]).tick()

    assert sqs.queues["main-dlq"] == []
    assert backend.run_store.get(run.run_id).status is Status.RUNNING


class FakeS3:
    """Just enough S3 for run records: conditional puts on ETags, and listing by prefix."""

    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.objects: dict[str, tuple[bytes, str]] = {}
        self.versions = 0
        # Called once, just before the next put of a key starting with hook_prefix, e.g. to make it conflict
        self.before_put = None
        self.hook_prefix = "runs/"

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self.exceptions.NoSuchKey
        body, etag = self.objects[Key]
        return {"Body": io.BytesIO(body), "ETag": etag}

    def put_object(self, Bucket, Key, Body, ContentType=None, IfMatch=None, IfNoneMatch=None):
        if self.before_put is not None and Key.startswith(self.hook_prefix):
            hook, self.before_put = self.before_put, None
            hook()
        if IfMatch is not None and self.objects.get(Key, (None, None))[1] != IfMatch:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        if IfNoneMatch == "*" and Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.versions += 1
        self.objects[Key] = (Body, f'"{self.versions}"')

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        s3 = self

        class Paginator:
            def paginate(self, Bucket, Prefix):
                keys = sorted(key for key in s3.objects if key.startswith(Prefix))
                return [{"Contents": [{"Key": key} for key in keys]}]

        return Paginator()


def test_s3_update_retries_when_another_writer_wins():
    s3 = FakeS3()
    store = S3RunStore(s3, "bucket")
    run = TaskRun.new("etl", "ingest", utcnow())
    store.put(run.started())
    # The watchdog marks the run lost just as its worker records it succeeded
    s3.before_put = lambda: store.put(store.get(run.run_id).failed("lost"))

    calls = []

    def succeed(r):
        calls.append(r.status)
        return r.succeeded() if r.status is Status.RUNNING else None

    stored, changed = store.update(run.run_id, succeed)

    assert not changed
    assert stored.status is Status.FAILED
    # Read again after the conflict, when the run had already ended
    assert calls == [Status.RUNNING, Status.FAILED]


def test_stopped_reason_prefers_the_containers():
    oom = {
        "stoppedReason": "Essential container in task exited",
        "containers": [{"exitCode": 137, "reason": "OutOfMemoryError: Container killed due to memory usage"}],
    }
    crash = {"stoppedReason": "Essential container in task exited", "containers": [{"exitCode": 139}]}
    host = {"stoppedReason": "Host EC2 (instance i-0) terminated.", "containers": [{}]}

    assert _stopped_reason(oom) == "OutOfMemoryError: Container killed due to memory usage"
    assert _stopped_reason(crash) == "its container exited with exit code 139"
    assert _stopped_reason(host) == "Host EC2 (instance i-0) terminated."


def test_aws_worker_gone_asks_ecs_why(monkeypatch):
    class FakeECS:
        def describe_tasks(self, cluster, tasks):
            return {
                "tasks": [{"lastStatus": "STOPPED", "containers": [{"reason": "OutOfMemoryError: Container killed"}]}]
            }

    backend = AWSBackend.__new__(AWSBackend)
    backend.stack, backend.ecs = "taskbird-demo", FakeECS()
    now = utcnow()
    beat = Heartbeat("r", "etl", "arn:aws:ecs:us-east-1:1:task/taskbird-demo/abc", now)

    assert backend.worker_gone(beat, now + timedelta(seconds=30)) is None
    assert backend.worker_gone(beat, now + timedelta(minutes=3)) == "OutOfMemoryError: Container killed"


def test_template_wires_up_the_watchdog(pools):
    taskbird.Pool("etl")
    template = build_template(
        "taskbird-demo",
        "app",
        pools,
        Image("example@sha256:0", LINUX_ARM64),
        Network("vpc-0", ["subnet-0"], assign_public_ip=True),
        target="prod",
    )
    resources = template["Resources"]

    assert resources["EtlQueue"]["Properties"]["RedrivePolicy"]["maxReceiveCount"] == 1
    container = resources["EtlTaskDefinition"]["Properties"]["ContainerDefinitions"][0]
    assert container["Command"] == ["python", "-m", "taskbird", "worker", "--pool", "etl"]
    statements = resources["SchedulerRole"]["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]
    actions = {
        action for s in statements for action in ([s["Action"]] if isinstance(s["Action"], str) else s["Action"])
    }
    assert {
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "ecs:DescribeTasks",
        "ecs:StopTask",
        "s3:DeleteObject",
    } <= actions
