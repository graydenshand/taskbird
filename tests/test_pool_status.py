from types import SimpleNamespace

import taskbird
from taskbird._backend.abc import PoolStatus
from taskbird._backend.aws import AWSBackend, SQSQueue
from taskbird._scheduler import enqueue as enqueue_run


def test_local_pools_count_their_queues(pools, backend):
    pool = taskbird.Pool("default")
    idle = taskbird.Pool("idle")

    @pool.task()
    def job(): ...

    enqueue_run(backend, pool, "job")
    enqueue_run(backend, pool, "job")
    backend.queue("default").get(timeout=0)  # one claimed by a worker

    assert backend.pool_status([pool, idle]) == {
        "default": PoolStatus(queued=1, in_progress=1),
        "idle": PoolStatus(queued=0, in_progress=0),
    }


class FakeECS:
    meta = SimpleNamespace(region_name="us-west-2")

    def describe_services(self, cluster, services):
        assert cluster == "taskbird-app-prod"
        found = [
            {"serviceName": "default", "status": "ACTIVE", "runningCount": 1, "desiredCount": 2},
            {"serviceName": "old", "status": "INACTIVE", "runningCount": 0, "desiredCount": 0},
        ]
        return {"services": [s for s in found if s["serviceName"] in services]}


class FakeSQS:
    def get_queue_attributes(self, QueueUrl, AttributeNames):
        assert QueueUrl == "https://sqs/default"
        return {"Attributes": {"ApproximateNumberOfMessages": "5", "ApproximateNumberOfMessagesNotVisible": "1"}}


def test_aws_pool_status(pools):
    default, old, new = taskbird.Pool("default"), taskbird.Pool("old"), taskbird.Pool("new")
    aws = AWSBackend.__new__(AWSBackend)
    aws.stack = "taskbird-app-prod"
    aws.ecs, aws.sqs = FakeECS(), FakeSQS()
    aws._queues = {"default": SQSQueue(aws.sqs, "https://sqs/default")}

    # Pools without an active service (deleted, or not deployed yet) are left out
    assert aws.pool_status([default, old, new]) == {
        "default": PoolStatus(
            queued=5,
            in_progress=1,
            workers=1,
            desired_workers=2,
            metrics_url="https://us-west-2.console.aws.amazon.com/ecs/v2/clusters/taskbird-app-prod"
            "/services/default/health?region=us-west-2",
        )
    }
