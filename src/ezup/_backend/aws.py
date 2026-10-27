from .abc import Backend, Queue, RunStore


class AWSBackend(Backend):
    """SQS queue per pool, run records in S3."""

    def queue(self, pool_name: str) -> Queue:
        raise NotImplementedError("AWS queue not implemented yet.")

    @property
    def run_store(self) -> RunStore:
        raise NotImplementedError("AWS run store not implemented yet.")


def aws_deploy():
    """Deploy to AWS.

    The image runs ezup's own CLI with EZUP_APP and EZUP_BACKEND=aws set:

    - Worker (fargate service per pool): `python -m ezup worker --pool <name>`
    - Scheduler (lambda, invoked by EventBridge): one `Scheduler.tick` per invocation
    """
