import taskbird
from taskbird._backend.aws import Network, build_template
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


def test_only_upstream_workers_can_queue_downstream_pools(pools):
    etl, reports = taskbird.Pool("etl"), taskbird.Pool("reports")

    @etl.task()
    def ingest(): ...

    @reports.task(run_after=ingest)
    def report(): ...

    template = build_template(
        "taskbird-demo",
        "app",
        pools,
        Image("example@sha256:0", LINUX_ARM64),
        Network("vpc-0", ["subnet-0"], assign_public_ip=True),
    )

    assert sends_to(worker_statements(template, "Etl")) == ["ReportsQueue"]
    assert sends_to(worker_statements(template, "Reports")) == []
