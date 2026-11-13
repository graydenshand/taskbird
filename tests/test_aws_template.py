import pytest

import taskbird
from taskbird._backend.aws import DeployError, Network, build_template, find_permissions
from taskbird._images import LINUX_ARM64, Image


def worker_statements(template, pool_id):
    role = template["Resources"][f"{pool_id}TaskRole"]
    return role["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]


def sends_to(statements):
    """Logical ids of the queues a role may send messages to."""
    return [
        resource["Fn::GetAtt"][0]
        for statement in statements
        if "sqs:SendMessage" in statement["Action"]
        for resource in statement["Resource"]
    ]


def test_every_worker_can_queue_runs_in_every_pool(pools):
    # For enqueue(), which can queue any task, not just run_after's
    taskbird.Pool("etl"), taskbird.Pool("reports")

    template = build_template(
        "taskbird-demo",
        "app",
        pools,
        Image("example@sha256:0", LINUX_ARM64),
        Network("vpc-0", ["subnet-0"], assign_public_ip=True),
        target="prod",
    )

    assert sends_to(worker_statements(template, "Etl")) == ["EtlQueue", "ReportsQueue"]
    assert sends_to(worker_statements(template, "Reports")) == ["EtlQueue", "ReportsQueue"]


def build(pools, permissions=None):
    return build_template(
        "taskbird-demo",
        "app",
        pools,
        Image("example@sha256:0", LINUX_ARM64),
        Network("vpc-0", ["subnet-0"], assign_public_ip=True),
        target="prod",
        permissions=permissions,
    )


def role(template, pool_id):
    return template["Resources"][f"{pool_id}TaskRole"]["Properties"]


READ_LISTINGS = {"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::listings/*"}
WRITE_REPORTS = {"Effect": "Allow", "Action": "s3:PutObject", "Resource": "arn:aws:s3:::reports/*"}
S3_READ = "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"
BEDROCK = "arn:aws:iam::aws:policy/AmazonBedrockFullAccess"


def test_project_permissions_apply_to_every_pool_and_pool_permissions_add_to_them(pools):
    taskbird.Pool("etl"), taskbird.Pool("reports")
    config = {
        "policies": [S3_READ],
        "statements": [READ_LISTINGS],
        "pools": {"reports": {"policies": [BEDROCK, S3_READ], "statements": [WRITE_REPORTS]}},
    }

    template = build(pools, find_permissions(config, pools))

    assert role(template, "Etl")["ManagedPolicyArns"] == [S3_READ]
    assert role(template, "Reports")["ManagedPolicyArns"] == [S3_READ, BEDROCK]
    user_policies = {
        pool_id: [p for p in role(template, pool_id)["Policies"] if p["PolicyName"] == "taskbird-user"]
        for pool_id in ("Etl", "Reports")
    }
    assert user_policies["Etl"][0]["PolicyDocument"]["Statement"] == [READ_LISTINGS]
    assert user_policies["Reports"][0]["PolicyDocument"]["Statement"] == [READ_LISTINGS, WRITE_REPORTS]


def test_pools_without_permissions_get_only_taskbirds_own(pools):
    taskbird.Pool("etl")

    template = build(pools, find_permissions({}, pools))

    assert "ManagedPolicyArns" not in role(template, "Etl")
    assert [p["PolicyName"] for p in role(template, "Etl")["Policies"]] == ["taskbird-worker"]


@pytest.mark.parametrize(
    "config",
    [
        {"pools": {"etll": {"policies": [S3_READ]}}},  # a pool the app doesn't define
        {"policies": S3_READ},
        {"statements": ["s3:GetObject"]},
        {"pools": {"etl": {"statements": READ_LISTINGS}}},
        {"pools": [{"etl": {}}]},
    ],
)
def test_bad_permissions_are_rejected(pools, config):
    taskbird.Pool("etl")

    with pytest.raises(DeployError):
        find_permissions(config, pools)


def task_definition(template, pool_id):
    return template["Resources"][f"{pool_id}TaskDefinition"]["Properties"]


def test_pools_get_the_disk_they_ask_for(pools):
    taskbird.Pool("small"), taskbird.Pool("big", disk=150)
    template = build(pools)
    # Left out at Fargate's default, so existing task definitions don't change
    assert "EphemeralStorage" not in task_definition(template, "Small")
    assert task_definition(template, "Big")["EphemeralStorage"] == {"SizeInGiB": 150}


@pytest.mark.parametrize("disk", [0, 201, 50.5])
def test_disk_fargate_cant_give_is_rejected(pools, disk):
    taskbird.Pool("big", disk=disk)
    with pytest.raises(DeployError, match="disk="):
        build(pools)
