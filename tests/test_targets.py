import sys

import pytest
from click.testing import CliRunner

import taskbird
from taskbird._backend.aws import DeployError, Network, build_template, check_settings, target_stack
from taskbird._config import LOCAL_TARGET, Target, find_project_root, load_targets, resolve_target
from taskbird._images import LINUX_ARM64, Image
from taskbird.cli import cli

TARGETS = """
[tool.taskbird.aws]
subnets = ["subnet-shared"]
policies = ["arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"]

[tool.taskbird.targets.prod]
backend = "aws"
account = "111122223333"

[tool.taskbird.targets.dev]
backend = "aws"
subnets = ["subnet-dev"]
schedules = false
"""


@pytest.fixture
def root(tmp_path):
    def write(extra: str = ""):
        (tmp_path / "pyproject.toml").write_text(
            f'[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n{extra}'
        )
        return tmp_path

    return write


def test_only_local_without_configuration(root):
    assert load_targets(root()) == {"local": LOCAL_TARGET}
    assert resolve_target(root(), None)[0] == LOCAL_TARGET


def test_target_settings_override_the_backends_shared_ones(root):
    targets = load_targets(root(TARGETS))

    assert list(targets) == ["local", "prod", "dev"]
    assert targets["prod"].settings == {
        "subnets": ["subnet-shared"],
        "policies": ["arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"],
        "account": "111122223333",
    }
    assert targets["dev"].settings["subnets"] == ["subnet-dev"]
    assert targets["dev"].settings["schedules"] is False


def test_default_target(root):
    project = root('default_target = "prod"\n' + TARGETS)

    assert resolve_target(project, None)[0].name == "prod"
    assert resolve_target(project, "dev")[0].name == "dev"
    assert resolve_target(project, "local")[0] == LOCAL_TARGET


@pytest.mark.parametrize(
    ("config", "error"),
    [
        ('[tool.taskbird.targets.local]\nbackend = "aws"\n', "built in"),
        ('[tool.taskbird.targets.laptop]\nbackend = "local"\n', "only the built-in `local`"),
        ("[tool.taskbird.targets.prod]\n", "needs a `backend`"),
        ('[tool.taskbird.targets.prod]\nbackend = "gcp"\n', "needs a `backend`"),
        ('[tool.taskbird.targets.Prod]\nbackend = "aws"\n', "lowercase"),
        ('[tool.taskbird.targets.prod_1]\nbackend = "aws"\n', "lowercase"),
    ],
)
def test_bad_targets(root, config, error):
    with pytest.raises(ValueError, match=error):
        load_targets(root(config))


def test_unknown_targets(root):
    with pytest.raises(ValueError, match="No target named 'staging'. Targets: local, prod, dev"):
        resolve_target(root(TARGETS), "staging")
    with pytest.raises(ValueError, match="default_target 'staging' isn't a target"):
        resolve_target(root('default_target = "staging"\n' + TARGETS), None)


def test_stack_names():
    assert target_stack("Demo App", Target("prod", "aws")) == "taskbird-demo-app-prod"
    assert target_stack("demo", Target("prod", "aws", {"stack": "taskbird-demo"})) == "taskbird-demo"


@pytest.mark.parametrize(
    ("settings", "error"),
    [
        ({"subnet": ["subnet-0"]}, "Unknown settings for target 'prod': subnet"),
        ({"account": 111122223333}, "must be a str .quote it"),
        ({"schedules": "no"}, "`schedules` for target 'prod' must be a bool"),
        ({"retention_days": "90d"}, "`retention_days` for target 'prod' must be an int"),
        ({"retention_days": True}, "`retention_days` for target 'prod' must be a whole number of days"),
        ({"attachment_retention_days": 0}, "`attachment_retention_days` for target 'prod' must be a whole number"),
        ({"retention_days": 30, "attachment_retention_days": 90}, "can't be more than `retention_days`"),
    ],
)
def test_bad_aws_settings(settings, error):
    with pytest.raises(DeployError, match=error):
        check_settings(Target("prod", "aws", settings))


def test_template_names_the_target_and_can_turn_schedules_off(pools):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    def build(**kwargs):
        return build_template(
            "taskbird-demo-dev",
            "app",
            pools,
            Image("example@sha256:0", LINUX_ARM64),
            Network("vpc-0", ["subnet-0"], assign_public_ip=True),
            target="dev",
            **kwargs,
        )

    on, off = build(), build(schedules=False)
    env = on["Resources"]["SchedulerFunction"]["Properties"]["Environment"]["Variables"]
    assert env["TASKBIRD_TARGET"] == "dev"
    assert "TASKBIRD_BACKEND" not in env
    # The Lambda still runs every minute without schedules, for the watchdog; it just doesn't schedule
    assert on["Resources"]["SchedulerRule"]["Properties"]["State"] == "ENABLED"
    assert off["Resources"]["SchedulerRule"]["Properties"]["State"] == "ENABLED"
    assert env["TASKBIRD_SCHEDULES"] == "1"
    assert off["Resources"]["SchedulerFunction"]["Properties"]["Environment"]["Variables"]["TASKBIRD_SCHEDULES"] == "0"


@pytest.fixture
def cli_project(root, monkeypatch):
    """Run the CLI from a project with targets configured."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "modules", dict(sys.modules))
    monkeypatch.delenv("TASKBIRD_TARGET", raising=False)
    monkeypatch.delenv("TASKBIRD_APP", raising=False)

    def project(config: str):
        path = root(config)
        (path / "demo_app.py").write_text("import taskbird\n\npool = taskbird.Pool('default')\n")
        monkeypatch.chdir(path)
        return path

    return project


def test_cli_rejects_an_unknown_target(cli_project):
    cli_project(TARGETS)

    result = CliRunner().invoke(cli, ["--target", "staging", "tasks"])

    assert result.exit_code == 2
    assert "No target named 'staging'" in result.output


def test_deploy_needs_a_cloud_target(cli_project):
    cli_project(TARGETS)
    result = CliRunner().invoke(cli, ["deploy"])
    assert result.exit_code == 2
    assert "`deploy` needs a cloud target: e.g. `taskbird --target prod deploy`" in result.output

    cli_project("")
    result = CliRunner().invoke(cli, ["deploy"])
    assert "configure one in pyproject.toml" in result.output


def test_env_commands_use_the_local_target_by_default(cli_project):
    cli_project(TARGETS)

    result = CliRunner().invoke(cli, ["env", "set", "--plain", "LOG_LEVEL", "debug"])

    assert result.exit_code == 0, result.output
    assert result.output == "Set LOG_LEVEL (plain) for local.\n"


def test_project_root_skips_pyprojects_without_taskbird_config(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "unrelated"\n')
    script_dir = tmp_path / "scripts"
    script_dir.mkdir()

    assert find_project_root(script_dir) is None


def test_project_root_is_the_nearest_with_taskbird_config(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "outer"\n\n[tool.taskbird]\napp = "outer"\n')
    inner = tmp_path / "inner"
    (inner / "src").mkdir(parents=True)
    (inner / "pyproject.toml").write_text('[project]\nname = "inner"\n\n[tool.taskbird]\napp = "inner"\n')

    assert find_project_root(inner / "src") == inner


def test_script_inside_an_unrelated_project_runs_from_its_own_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "modules", dict(sys.modules))
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "unrelated"\n')
    script_dir = tmp_path / "example"
    script_dir.mkdir()
    (script_dir / "example.py").write_text(
        'import taskbird\n\npool = taskbird.Pool("default")\n\n\n@pool.task()\ndef hello(): ...\n'
    )
    monkeypatch.chdir(script_dir)

    result = CliRunner().invoke(cli, ["--app", "example", "tasks"])

    assert result.exit_code == 0, result.output
    assert "default.hello" in result.output


def test_unparseable_pyproject_is_a_usage_error(tmp_path, monkeypatch):
    (tmp_path / "pyproject.toml").write_text("[tool.taskbird\n")
    monkeypatch.chdir(tmp_path)

    result = CliRunner().invoke(cli, ["--app", "demo_app", "tasks"])

    assert result.exit_code == 2
    assert "Can't parse" in result.output
