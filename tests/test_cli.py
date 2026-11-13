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
