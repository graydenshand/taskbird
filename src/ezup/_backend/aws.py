import base64
from pathlib import Path

from ezup._images import LINUX_AMD64, LINUX_ARM64, Image, build_and_push, docker_login

from .abc import Backend, Queue, RunStore

# How ECS and Lambda spell each Docker platform; both run either architecture
ECS_ARCHITECTURES = {LINUX_ARM64: "ARM64", LINUX_AMD64: "X86_64"}
LAMBDA_ARCHITECTURES = {LINUX_ARM64: "arm64", LINUX_AMD64: "x86_64"}


class AWSBackend(Backend):
    """SQS queue per pool, run records in S3."""

    def queue(self, pool_name: str) -> Queue:
        raise NotImplementedError("AWS queue not implemented yet.")

    @property
    def run_store(self) -> RunStore:
        raise NotImplementedError("AWS run store not implemented yet.")


def ensure_repository(ecr, name: str) -> str:
    """Create the ECR repository if it doesn't exist and return its URI."""
    try:
        response = ecr.describe_repositories(repositoryNames=[name])
    except ecr.exceptions.RepositoryNotFoundException:
        response = ecr.create_repository(repositoryName=name)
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


def aws_deploy():
    """Deploy to AWS.

    The image runs ezup's own CLI with EZUP_APP and EZUP_BACKEND=aws set:

    - Worker (fargate service per pool): `python -m ezup worker --pool <name>`
    - Scheduler (lambda, invoked by EventBridge): one `Scheduler.tick` per invocation
    """
