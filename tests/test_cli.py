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
