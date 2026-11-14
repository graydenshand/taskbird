import sys

import pytest
from click.testing import CliRunner

from taskbird.cli import cli

APP = """
from datetime import datetime, timedelta

import taskbird

etl = taskbird.Pool("etl")
reports = taskbird.Pool("reports")


@etl.task(schedule=timedelta(hours=1))
def ingest(): ...


@reports.task(run_after=ingest)
def report(): ...


@reports.task(schedule=datetime(2026, 12, 1, 9))
def kickoff(): ...


@reports.task()
def manual(): ...
"""


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Write an app module to a fresh project directory and run the CLI from it."""
    # load_app puts the project root on sys.path and imports the module; undo both
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "modules", dict(sys.modules))
    monkeypatch.chdir(tmp_path)

    def project(source: str):
        (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n')
        (tmp_path / "demo_app.py").write_text(source)
        return CliRunner().invoke(cli, ["tasks"])

    return project


def test_tasks_lists_every_task_and_its_trigger(project):
    result = project(APP)

    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        "TASK             TRIGGER",
        "etl.ingest       every 1h",
        "reports.report   after etl.ingest",
        "reports.kickoff  once at 2026-12-01T09:00:00+00:00",
        "reports.manual   -",
    ]


def test_tasks_with_no_tasks(project):
    result = project("")

    assert result.exit_code == 0, result.output
    assert result.output == "App 'demo_app' defines no tasks.\n"


@pytest.mark.parametrize(
    ("ref", "queued"),
    [("reports.report", "reports.report"), ("ingest", "etl.ingest")],
)
def test_enqueue_by_qualified_or_unique_name(project, ref, queued):
    project(APP)

    result = CliRunner().invoke(cli, ["enqueue", ref])

    assert result.exit_code == 0, result.output
    assert result.output.startswith(f"Queued {queued} as ")


@pytest.mark.parametrize(
    ("ref", "error"),
    [
        ("etl.missing", "No task 'etl.missing'."),
        ("report", "Task 'report' is in several pools; use one of etl.report, reports.report."),
    ],
)
def test_enqueue_unknown_or_ambiguous(project, ref, error):
    project(APP + "\n\n@etl.task()\ndef report(): ...\n")

    result = CliRunner().invoke(cli, ["enqueue", ref])

    assert result.exit_code == 2
    assert error in result.output


def _failed_run(root):
    """A failed run of etl.ingest, with a log and an attachment, in the local target under `root`."""
    import io

    from taskbird import TaskRun
    from taskbird._backend.local import LocalBackend
    from taskbird._runs import utcnow

    store = LocalBackend(root / ".taskbird").run_store
    run = TaskRun.new("etl", "ingest", utcnow(), inputs={"path": "a.csv"}).started().failed("Traceback...\nBoom\n")
    store.put(run)
    store.put_log(run.run_id, "ingesting\nTraceback...\nBoom\n")
    store.put_attachment(run.run_id, "report.pdf", io.BytesIO(b"%PDF"))
    return run


def test_runs_show(project, tmp_path):
    project(APP)
    run = _failed_run(tmp_path)

    result = CliRunner().invoke(cli, ["runs", "show", run.run_id.upper()])

    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[0] == f"Run            {run.run_id}"
    assert "Task           etl.ingest" in lines
    assert "Status         failed" in lines
    assert 'Inputs         {"path": "a.csv"}' in lines
    assert "Attachments    report.pdf (4 bytes)" in lines
    assert "Traceback...\nBoom\n" in result.output
    assert lines[-1] == f"Output: taskbird --target local logs {run.run_id}"


def test_logs(project, tmp_path):
    project(APP)
    run = _failed_run(tmp_path)

    result = CliRunner().invoke(cli, ["logs", run.run_id])

    assert result.exit_code == 0, result.output
    assert result.output == "ingesting\nTraceback...\nBoom\n"


@pytest.mark.parametrize("command", ["runs show", "logs"])
def test_unknown_run_names_the_target(project, command):
    project(APP)

    result = CliRunner().invoke(cli, [*command.split(), "019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d"])

    assert result.exit_code == 1
    assert "No run 019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d on local. Use --target" in result.output


def test_runs_show_rejects_bad_ids(project):
    project(APP)

    result = CliRunner().invoke(cli, ["runs", "show", "../etc/passwd"])

    assert result.exit_code == 2
    assert "isn't a run id" in result.output


FLAKY_APP = """
import taskbird
from datetime import timedelta

etl = taskbird.Pool("etl")
calls = []


@etl.task(retries=1, retry_delay=timedelta(0))
def ingest(fails: str = "0"):
    calls.append(fails)
    if len(calls) <= int(fails):
        raise RuntimeError("flaky")
"""


@pytest.fixture
def worker(tmp_path, pools, monkeypatch):
    """Workers for every pool the CLI's app defines, running in the background on the local target."""
    import threading
    import time

    from taskbird._backend.local import LocalBackend
    from taskbird._worker import Worker

    monkeypatch.setattr("taskbird._history.POLL_INTERVAL", 0.01)
    stop = threading.Event()

    def loop():
        backend = LocalBackend(tmp_path / ".taskbird")
        while not stop.is_set():
            found = list(pools)
            for pool in found:
                Worker(backend, pool, found).poll(timeout=0)
            time.sleep(0.01)

    thread = threading.Thread(target=loop, daemon=True)
    thread.start()
    yield
    stop.set()
    thread.join()


@pytest.mark.parametrize(
    ("fails", "exit_code", "status"),
    [("0", 0, "succeeded"), ("1", 0, "succeeded"), ("5", 1, "failed")],
)
def test_enqueue_wait(project, worker, fails, exit_code, status):
    project(FLAKY_APP)

    result = CliRunner().invoke(cli, ["enqueue", "ingest", "-i", f"fails={fails}", "--wait", "--timeout", "10"])

    assert result.exit_code == exit_code, result.output
    assert result.output.startswith("Queued etl.ingest as ")
    assert f" {status}\n" in result.output
    if fails != "0":
        assert "Attempt 1 failed; retrying as " in result.output
    if exit_code:
        assert "RuntimeError: flaky" in result.output
        assert "Output: taskbird --target local logs " in result.output


def test_enqueue_wait_times_out(project):
    project(FLAKY_APP)

    result = CliRunner().invoke(cli, ["enqueue", "ingest", "--wait", "--timeout", "0.05"])

    assert result.exit_code == 1
    assert "Stopped waiting: etl.ingest " in result.output
    assert "is still queued after 0.05s." in result.output


def test_enqueue_timeout_needs_wait(project):
    project(FLAKY_APP)

    result = CliRunner().invoke(cli, ["enqueue", "ingest", "--timeout", "10"])

    assert result.exit_code == 2
    assert "--timeout only applies with --wait" in result.output


def _runs(root):
    """A succeeded etl.ingest, a failed one and a queued reports.manual, oldest first."""
    from taskbird import TaskRun
    from taskbird._backend.local import LocalBackend
    from taskbird._runs import utcnow

    store = LocalBackend(root / ".taskbird").run_store
    found = [
        TaskRun.new("etl", "ingest", utcnow()).started().succeeded(),
        TaskRun.new("etl", "ingest", utcnow()).started().failed("boom"),
        TaskRun.new("reports", "manual", utcnow()),
    ]
    for run in found:
        store.put(run)
    return found


def test_runs_lists_newest_first(project, tmp_path):
    project(APP)
    ok, failed, queued = _runs(tmp_path)

    result = CliRunner().invoke(cli, ["runs"])

    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines[0].split() == ["RUN", "TASK", "STATUS", "QUEUED", "DURATION"]
    assert [line.split()[:3] for line in lines[1:]] == [
        [queued.run_id, "reports.manual", "queued"],
        [failed.run_id, "etl.ingest", "failed"],
        [ok.run_id, "etl.ingest", "succeeded"],
    ]
    assert lines[1].endswith("  -")


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["--task", "etl.ingest"], [1, 0]),
        (["--task", "ingest", "--status", "failed"], [1]),
        (["--status", "failed", "--status", "queued"], [2, 1]),
        (["--limit", "1"], [2]),
        (["--since", "1h"], [2, 1, 0]),
        (["--since", "2000-01-01"], [2, 1, 0]),
        (["--since", "2999-01-01T00:00:00+00:00"], []),
        (["--since", "2000-01-01", "--until", "2999-01-01"], [2, 1, 0]),
        (["--since", "2000-01-01", "--until", "2001-01-01"], []),
        (["--until", "1h"], []),
    ],
)
def test_runs_filters(project, tmp_path, args, expected):
    project(APP)
    found = _runs(tmp_path)

    result = CliRunner().invoke(cli, ["runs", "--json", *args])

    assert result.exit_code == 0, result.output
    import json

    assert [run["run_id"] for run in json.loads(result.output)] == [found[i].run_id for i in expected]


def test_runs_with_none(project):
    project(APP)

    result = CliRunner().invoke(cli, ["runs"])

    assert result.exit_code == 0
    assert result.output.startswith("No runs on local since ")


@pytest.mark.parametrize(
    ("args", "error"),
    [
        (["--since", "yesterday"], "expected a duration such as 12h or 7d"),
        (["--until", "tomorrow"], "Invalid value for '--until'"),
        (["--task", "missing"], "No task 'missing'."),
        (["--status", "exploded"], "'exploded' is not one of"),
        (["--limit", "0"], "0 is not in the range x>=1"),
    ],
)
def test_runs_bad_options(project, args, error):
    project(APP)

    result = CliRunner().invoke(cli, ["runs", *args])

    assert result.exit_code == 2
    assert error in result.output


def test_runs_show_json(project, tmp_path):
    import json

    project(APP)
    run = _failed_run(tmp_path)

    result = CliRunner().invoke(cli, ["runs", "show", "--json", run.run_id])

    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert (data["run_id"], data["status"], data["inputs"]) == (run.run_id, "failed", {"path": "a.csv"})
    assert [(a["name"], a["size"]) for a in data["attachments"]] == [("report.pdf", 4)]


def test_logs_follow_prints_new_output_until_the_run_finishes(project, tmp_path, monkeypatch):
    import threading
    import time

    from taskbird import TaskRun
    from taskbird._backend.local import LocalBackend
    from taskbird._runs import utcnow

    project(APP)
    monkeypatch.setattr("taskbird.cli.FOLLOW_INTERVAL", 0.01)
    store = LocalBackend(tmp_path / ".taskbird").run_store
    run = TaskRun.new("etl", "ingest", utcnow())
    store.put(run)

    def work():
        time.sleep(0.05)
        store.put(run.started())
        store.put_log(run.run_id, "one\n")
        time.sleep(0.05)
        store.put_log(run.run_id, "one\ntwo\n")
        time.sleep(0.05)
        # The log keeps its tail when it gets long
        store.put_log(run.run_id, "[taskbird: 4 earlier characters dropped]\ntwo\nthree")
        store.put(run.started().succeeded())

    threading.Thread(target=work).start()
    result = CliRunner().invoke(cli, ["logs", "--follow", run.run_id])

    assert result.exit_code == 0, result.output
    assert result.output == (
        "taskbird: etl.ingest is queued; waiting for it to start\n"
        "one\ntwo\nthree\n"
        f"taskbird: etl.ingest {run.run_id} succeeded\n"
    )


def test_split_log():
    from taskbird.cli import _split_log

    assert _split_log("abc") == (0, "abc")
    assert _split_log("[taskbird: 12 earlier characters dropped]\nabc") == (12, "abc")


def test_attachments_list_and_get(project, tmp_path):
    project(APP)
    run = _failed_run(tmp_path)

    listed = CliRunner().invoke(cli, ["attachments", "list", run.run_id])
    saved = CliRunner().invoke(cli, ["attachments", "get", run.run_id, "report.pdf"])
    renamed = CliRunner().invoke(cli, ["attachments", "get", run.run_id, "report.pdf", "-o", "out/r.pdf"])
    piped = CliRunner().invoke(cli, ["attachments", "get", run.run_id, "report.pdf", "-o", "-"])

    assert listed.exit_code == 0, listed.output
    assert listed.output.splitlines()[0].split() == ["NAME", "SIZE", "UPDATED"]
    assert listed.output.splitlines()[1].split()[:2] == ["report.pdf", "4"]
    assert saved.exit_code == 0, saved.output
    assert (tmp_path / "report.pdf").read_bytes() == b"%PDF"
    assert "Saved report.pdf (4 bytes) to report.pdf" in saved.output
    assert renamed.exit_code == 0, renamed.output
    assert (tmp_path / "out" / "r.pdf").read_bytes() == b"%PDF"
    assert piped.exit_code == 0
    assert piped.stdout_bytes == b"%PDF"


@pytest.mark.parametrize(
    ("name", "exit_code", "error"),
    [
        ("missing.csv", 1, "has no attachment 'missing.csv'. It has: report.pdf."),
        ("../secrets", 2, "must be 1-200 letters"),
    ],
)
def test_attachments_get_errors(project, tmp_path, name, exit_code, error):
    project(APP)
    run = _failed_run(tmp_path)

    result = CliRunner().invoke(cli, ["attachments", "get", run.run_id, name])

    assert result.exit_code == exit_code
    assert error in result.output
