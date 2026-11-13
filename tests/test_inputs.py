import json
import sys
from datetime import UTC, datetime, timedelta

import pytest
from click.testing import CliRunner

import taskbird
from taskbird import InputError, Status, TaskRun
from taskbird._backend.local import LocalBackend
from taskbird._scheduler import enqueue as enqueue_run
from taskbird.cli import cli


def test_inputs_are_passed_as_keyword_arguments_and_recorded(pools, backend, drain, all_runs):
    calls = []
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest(path, *, overwrite=False):
        calls.append((path, overwrite))

    enqueue_run(backend, pool, "ingest", inputs={"path": "a.csv", "overwrite": True})
    drain()

    assert calls == [("a.csv", True)]
    [run] = all_runs()
    assert run.status is Status.SUCCEEDED
    assert run.inputs == {"path": "a.csv", "overwrite": True}


def test_a_task_queues_one_run_per_item(pools, backend, drain, all_runs):
    seen = []
    pool = taskbird.Pool("default")

    @pool.task()
    def transcribe(video_id):
        seen.append(video_id)

    @pool.task()
    def check():
        for video_id in ["a", "b"]:
            taskbird.enqueue(transcribe, video_id=video_id)

    caller = enqueue_run(backend, pool, "check")
    drain()

    assert sorted(seen) == ["a", "b"]
    queued = [run for run in all_runs() if run.task == "transcribe"]
    assert [run.triggered_by for run in queued] == [caller.run_id, caller.run_id]


def test_inputs_arrive_as_json_would_return_them(pools, backend, all_runs):
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest(paths): ...

    run = enqueue_run(backend, pool, "ingest", inputs={"paths": ("a.csv", "b.csv")})

    assert run.inputs == {"paths": ["a.csv", "b.csv"]}
    assert all_runs()[0].inputs == {"paths": ["a.csv", "b.csv"]}


@pytest.mark.parametrize(
    ("inputs", "error"),
    [
        ({}, "missing a required argument: 'path'"),
        ({"path": "a", "nope": 1}, "unexpected keyword argument 'nope'"),
        ({"path": datetime(2026, 1, 1)}, "must be JSON values"),
        ({"path": float("nan")}, "must be JSON values"),
        ({"path": "x" * 20_000}, "over the 16 KB limit"),
    ],
)
def test_bad_inputs_queue_nothing(pools, backend, all_runs, inputs, error):
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest(path): ...

    with pytest.raises(InputError, match=error):
        enqueue_run(backend, pool, "ingest", inputs=inputs)
    assert all_runs() == []


def test_enqueue_takes_an_input_named_task(pools, backend, drain):
    got = []
    pool = taskbird.Pool("default")

    @pool.task()
    def handle(task):
        got.append(task)

    @pool.task()
    def caller():
        taskbird.enqueue(handle, task="t")

    enqueue_run(backend, pool, "caller")
    drain()

    assert got == ["t"]


def test_inputs_that_no_longer_match_fail_the_run(pools, backend, drain, all_runs):
    pool = taskbird.Pool("default")

    @pool.task()
    def ingest(path): ...

    enqueue_run(backend, pool, "ingest", inputs={"path": "a.csv"})
    # Redefined between queueing and running, as by a deploy
    pool.tasks.clear()

    @pool.task()
    def ingest(): ...  # noqa: F811

    drain()

    [run] = all_runs()
    assert run.status is Status.FAILED
    assert "unexpected keyword argument 'path'" in run.error


@pytest.mark.parametrize(
    "schedule",
    [
        {"schedule": timedelta(hours=1)},
        {"schedule": datetime(2030, 1, 1)},
        {"schedule": "@daily"},
        {"run_after": "upstream"},
    ],
)
def test_scheduled_tasks_need_defaults_for_every_parameter(pools, schedule):
    pool = taskbird.Pool("default")

    @pool.task()
    def upstream(): ...

    if "run_after" in schedule:
        schedule = {"run_after": upstream}

    with pytest.raises(ValueError, match="parameters need defaults"):

        @pool.task(**schedule)
        def ingest(path): ...

    @pool.task(**schedule)
    def ingest_default(path="latest"): ...


def test_records_from_before_inputs_load_with_none_given():
    run = TaskRun.new("default", "ingest", datetime.now(UTC))
    data = json.loads(run.to_json())
    del data["inputs"]

    assert TaskRun.from_json(json.dumps(data)).inputs == {}


APP = """
import taskbird

pool = taskbird.Pool("default")


@pool.task()
def ingest(path, limit=10): ...
"""


@pytest.fixture
def cli_project(tmp_path, monkeypatch):
    # load_app puts the project root on sys.path and imports the module; undo both
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "modules", dict(sys.modules))
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n')
    (tmp_path / "demo_app.py").write_text(APP)

    def queued_inputs():
        store = LocalBackend(tmp_path / ".taskbird").run_store
        return [store.get(run_id).inputs for run_id in store.list_ids(datetime.fromtimestamp(0, UTC))]

    return queued_inputs


@pytest.mark.parametrize(
    ("args", "stdin", "inputs"),
    [
        (["-i", "path=a=b.csv"], None, {"path": "a=b.csv"}),
        (["--json", '{"path": "a.csv", "limit": 5}'], None, {"path": "a.csv", "limit": 5}),
        (["--json", '{"limit": 5}', "-i", "path=a.csv"], None, {"limit": 5, "path": "a.csv"}),
        (["--json", "-"], '{"path": "a.csv"}', {"path": "a.csv"}),
    ],
)
def test_cli_enqueue_with_inputs(cli_project, args, stdin, inputs):
    result = CliRunner().invoke(cli, ["enqueue", "ingest", *args], input=stdin)

    assert result.exit_code == 0, result.output
    assert cli_project() == [inputs]


@pytest.mark.parametrize(
    ("args", "error"),
    [
        ([], "missing a required argument: 'path'"),
        (["-i", "path"], "expected KEY=VALUE"),
        (["--json", "[1]"], "must be a JSON object"),
        (["--json", "{"], "not valid JSON"),
        (["--json", '{"path": "a"}', "-i", "path=b"], "'path' is given more than once"),
    ],
)
def test_cli_enqueue_rejects_bad_inputs(cli_project, args, error):
    result = CliRunner().invoke(cli, ["enqueue", "ingest", *args])

    assert result.exit_code == 2
    assert error in result.output
    assert cli_project() == []
