import os
import stat

import pytest
from click.testing import CliRunner
from test_aws_template import worker_statements
from test_cli import APP

import taskbird
from taskbird import Status, _env
from taskbird._backend.aws import Network, SSMEnvStore, build_template
from taskbird._backend.local import FileEnvStore
from taskbird._images import LINUX_ARM64, Image
from taskbird._scheduler import enqueue
from taskbird._worker import Worker
from taskbird.cli import cli


@pytest.fixture(autouse=True)
def clean_environ(monkeypatch):
    """Workers set variables in os.environ; each test starts and ends without them."""
    monkeypatch.setattr(os, "environ", os.environ.copy())
    _env._shadowed.clear()
    yield
    _env.reset()


@pytest.fixture
def store(tmp_path):
    return FileEnvStore(tmp_path / ".taskbird" / "env.json")


def test_file_store_round_trip(store):
    store.put("API_KEY", "hunter2", secret=True)
    store.put("LOG_LEVEL", "info", secret=False)
    store.put("LOG_LEVEL", "debug", secret=False)

    assert store.values() == {"API_KEY": "hunter2", "LOG_LEVEL": "debug"}
    listed = store.list()
    assert [(var.name, var.secret, var.value) for var in listed] == [
        ("API_KEY", True, None),
        ("LOG_LEVEL", False, "debug"),
    ]
    assert all(var.updated_at is not None for var in listed)

    assert store.delete("API_KEY") is True
    assert store.delete("API_KEY") is False
    assert store.values() == {"LOG_LEVEL": "debug"}


def test_file_store_is_owner_only(store):
    store.put("API_KEY", "hunter2", secret=True)

    assert stat.S_IMODE(store.path.stat().st_mode) == 0o600


@pytest.mark.parametrize(
    "name", ["", "../escape", "has space", "a/b", "a.b", "a-b", "1ABC", "x" * 129, "TASKBIRD_STACK", "aws_region"]
)
def test_invalid_names_are_rejected(store, name):
    with pytest.raises(ValueError):
        store.put(name, "value", secret=True)
    with pytest.raises(ValueError):
        store.delete(name)


class FakeSSM:
    """The slice of the SSM client SSMEnvStore uses, with SecureStrings 'encrypted' by reversing them."""

    class exceptions:
        class ParameterNotFound(Exception):
            pass

    def __init__(self):
        self.params: dict[str, tuple[str, str]] = {}

    def put_parameter(self, Name, Value, Type, Overwrite, Tier):
        self.params[Name] = (Value, Type)

    def delete_parameter(self, Name):
        if self.params.pop(Name, None) is None:
            raise self.exceptions.ParameterNotFound

    def get_paginator(self, operation):
        assert operation == "get_parameters_by_path"
        return self

    def paginate(self, Path, Recursive, WithDecryption):
        def shown(value, type_):
            return value if WithDecryption or type_ == "String" else value[::-1]

        return [
            {
                "Parameters": [
                    {"Name": name, "Value": shown(value, type_), "Type": type_}
                    for name, (value, type_) in self.params.items()
                    if name.startswith(Path + "/") and "/" not in name.removeprefix(Path + "/")
                ]
            }
        ]


def test_ssm_store_stores_secrets_as_secure_strings():
    ssm = FakeSSM()
    store = SSMEnvStore(ssm, "taskbird-demo")
    store.put("API_KEY", "hunter2", secret=True)
    store.put("LOG_LEVEL", "debug", secret=False)
    ssm.params["/taskbird-other/API_KEY"] = ("not ours", "SecureString")

    assert ssm.params["/taskbird-demo/API_KEY"] == ("hunter2", "SecureString")
    assert ssm.params["/taskbird-demo/LOG_LEVEL"] == ("debug", "String")
    assert store.values() == {"API_KEY": "hunter2", "LOG_LEVEL": "debug"}
    assert [(var.name, var.secret, var.value) for var in store.list()] == [
        ("API_KEY", True, None),
        ("LOG_LEVEL", False, "debug"),
    ]


def test_apply_sets_removes_and_restores(monkeypatch):
    monkeypatch.setenv("HOME_REGION", "original")
    monkeypatch.delenv("API_KEY", raising=False)

    _env.apply({"API_KEY": "one", "HOME_REGION": "shadowed"})
    assert os.environ["API_KEY"] == "one"
    assert os.environ["HOME_REGION"] == "shadowed"

    _env.apply({"API_KEY": "two"})
    assert os.environ["API_KEY"] == "two"
    assert os.environ["HOME_REGION"] == "original"

    _env.apply({})
    assert "API_KEY" not in os.environ
    assert os.environ["HOME_REGION"] == "original"


def test_worker_runs_tasks_with_the_current_variables(pools, backend, store, all_runs):
    seen = []
    pool = taskbird.Pool("default")

    @pool.task()
    def hello():
        seen.append(os.environ.get("NAME"))

    worker = Worker(backend, pool, pools, env=store)
    store.put("NAME", "first", secret=False)
    enqueue(backend, pool, "hello")
    worker.poll(timeout=0)
    store.put("NAME", "second", secret=True)
    enqueue(backend, pool, "hello")
    worker.poll(timeout=0)
    store.delete("NAME")
    enqueue(backend, pool, "hello")
    worker.poll(timeout=0)

    assert seen == ["first", "second", None]
    assert all(run.status is Status.SUCCEEDED for run in all_runs())


def test_a_run_fails_when_variables_cant_be_loaded(pools, backend, all_runs):
    pool = taskbird.Pool("default")

    @pool.task()
    def hello(): ...

    class Unreachable(FileEnvStore):
        def values(self):
            raise taskbird._backend.abc.BackendError("SSM is down")

    enqueue(backend, pool, "hello")
    Worker(backend, pool, pools, env=Unreachable(None)).poll(timeout=0)

    [run] = all_runs()
    assert run.status is Status.FAILED
    assert "SSM is down" in run.error


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A project directory with the CLI test app, run from inside it."""
    import sys

    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "modules", dict(sys.modules))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TASKBIRD_TARGET", raising=False)
    monkeypatch.delenv("TASKBIRD_APP", raising=False)
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n')
    (tmp_path / "demo_app.py").write_text(APP)
    return tmp_path


def test_cli_set_list_delete(project):
    runner = CliRunner()
    store = FileEnvStore(project / ".taskbird" / "env.json")

    # Not a terminal, so the value comes from stdin; echo's newline isn't part of it
    result = runner.invoke(cli, ["env", "set", "API_KEY"], input="hunter2\n")
    assert result.exit_code == 0, result.output
    result = runner.invoke(cli, ["env", "set", "--plain", "LOG_LEVEL", "debug"])
    assert result.exit_code == 0, result.output
    assert store.values() == {"API_KEY": "hunter2", "LOG_LEVEL": "debug"}
    assert [var.secret for var in store.list()] == [True, False]

    result = runner.invoke(cli, ["env", "list"])
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[0].split() == ["NAME", "UPDATED", "VALUE"]
    assert lines[1].startswith("API_KEY ") and lines[1].endswith("(secret)")
    assert lines[2].startswith("LOG_LEVEL ") and lines[2].endswith("debug")
    assert "hunter2" not in result.output

    result = runner.invoke(cli, ["env", "delete", "API_KEY"])
    assert result.exit_code == 0, result.output
    result = runner.invoke(cli, ["env", "delete", "API_KEY"])
    assert result.exit_code == 1
    assert "No variable named 'API_KEY'" in result.output


@pytest.mark.parametrize(
    ("args", "stdin"),
    [
        (["bad/name"], "x"),
        (["API_KEY"], ""),
        (["API_KEY", "hunter2"], ""),  # secrets never come from arguments
    ],
)
def test_cli_set_rejects_bad_input(project, args, stdin):
    result = CliRunner().invoke(cli, ["env", "set", *args], input=stdin)

    assert result.exit_code == 2


def test_workers_may_read_only_their_projects_variables(pools):
    taskbird.Pool("etl")

    template = build_template(
        "taskbird-demo",
        "app",
        pools,
        Image("example@sha256:0", LINUX_ARM64),
        Network("vpc-0", ["subnet-0"], assign_public_ip=True),
        target="prod",
    )

    ssm = [s for s in worker_statements(template, "Etl") if str(s["Action"]).startswith("ssm:")]
    assert ssm == [
        {
            "Effect": "Allow",
            "Action": "ssm:GetParametersByPath",
            "Resource": {
                "Fn::Sub": "arn:${AWS::Partition}:ssm:${AWS::Region}:${AWS::AccountId}:parameter/taskbird-demo"
            },
        }
    ]
