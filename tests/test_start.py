"""`taskbird start` end to end: real worker processes, killed, timed out and cancelled mid-run."""

import os
import signal
import subprocess
import sys
import time
from datetime import timedelta
from itertools import pairwise

import pytest

from taskbird import Status
from taskbird._backend.local import FileEnvStore, LocalBackend
from taskbird._runs import TaskRun, utcnow
from taskbird._scheduler import cancel_run

APP = """
import os
import signal
import time
from itertools import pairwise
from datetime import timedelta
from datetime import timedelta

import taskbird


def alert(run):
    with open(os.environ["ALERTS"], "a") as f:
        f.write(f"{run.task}: {run.error.splitlines()[0]}\\n")


# A pool each, so the runs go at once
killed = taskbird.Pool("killed", failure_handler=alert)
hangs = taskbird.Pool("hangs", failure_handler=alert)
cancels = taskbird.Pool("cancels", failure_handler=alert)


@killed.task()
def oom():
    print("allocating")
    time.sleep(1)  # long enough for the output to be saved
    os.kill(os.getpid(), signal.SIGKILL)  # what the kernel does to a process out of memory


@hangs.task(timeout=timedelta(seconds=1))
def hang():
    print("waiting on the network")
    time.sleep(60)


@cancels.task()
def forever():
    time.sleep(60)


@cancels.task()
def after():
    print("the worker was replaced")
"""


def wait_for(condition, seconds=30.0):
    deadline = time.monotonic() + seconds
    while not (result := condition()):
        if time.monotonic() > deadline:
            raise AssertionError("timed out waiting")
        time.sleep(0.1)
    return result


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_start_handles_killed_hung_and_cancelled_runs(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n')
    (tmp_path / "demo_app.py").write_text(APP)
    alerts = tmp_path / "alerts.txt"
    # The handler finds the file through the project's variables, so they're loaded where it runs
    FileEnvStore(tmp_path / ".taskbird" / "env.json").put("ALERTS", str(alerts), secret=False)
    backend = LocalBackend(tmp_path / ".taskbird")

    def queue(pool, task):
        run = TaskRun.new(pool, task, utcnow())
        backend.run_store.put(run)
        backend.queue(pool).put(run)
        return run

    def status(run):
        return backend.run_store.get(run.run_id).status

    oom, hang, forever = queue("killed", "oom"), queue("hangs", "hang"), queue("cancels", "forever")
    env = {k: v for k, v in os.environ.items() if not k.startswith("TASKBIRD_")}
    start = subprocess.Popen(
        [sys.executable, "-m", "taskbird", "start"], cwd=tmp_path, env=env, stderr=subprocess.PIPE, text=True
    )
    try:
        wait_for(lambda: status(forever) is Status.RUNNING)
        cancel_run(backend, forever.run_id)
        after = queue("cancels", "after")

        wait_for(lambda: status(after) is Status.SUCCEEDED)
        wait_for(lambda: alerts.exists() and len(alerts.read_text().splitlines()) == 2)
    finally:
        start.send_signal(signal.SIGINT)
        _, stderr = start.communicate(timeout=15)
    assert start.returncode == 0, stderr

    oom = backend.run_store.get(oom.run_id)
    assert oom.status is Status.FAILED
    assert oom.error.startswith("The worker running this task stopped: its process was killed by SIGKILL.")
    assert "ran out of memory" in oom.error
    assert "allocating" in backend.run_store.get_log(oom.run_id)

    hang = backend.run_store.get(hang.run_id)
    assert (hang.status, hang.error) == (Status.FAILED, "Timed out after 1s")
    assert "waiting on the network" in backend.run_store.get_log(hang.run_id)

    assert status(forever) is Status.CANCELLED
    assert "it was cancelled. Stopping the task." in backend.run_store.get_log(forever.run_id)

    # The handler was called once for each failure, and never for the cancelled run
    assert sorted(alerts.read_text().splitlines()) == [
        "hang: Timed out after 1s",
        f"oom: {oom.error}",
    ]
    assert backend.run_store.heartbeats() == []
    for pool in ("killed", "hangs", "cancels"):
        assert backend.queue(pool).counts() == (0, 0)


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_stopping_start_marks_runs_in_progress(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n')
    (tmp_path / "demo_app.py").write_text(APP)
    backend = LocalBackend(tmp_path / ".taskbird")
    run = TaskRun.new("cancels", "forever", utcnow())
    backend.run_store.put(run)
    backend.queue("cancels").put(run)
    env = {k: v for k, v in os.environ.items() if not k.startswith("TASKBIRD_")} | {"ALERTS": os.devnull}
    start = subprocess.Popen(
        [sys.executable, "-m", "taskbird", "start", "--pool", "cancels"], cwd=tmp_path, env=env, stderr=subprocess.PIPE
    )
    try:
        wait_for(lambda: backend.run_store.get(run.run_id).status is Status.RUNNING)
    finally:
        start.send_signal(signal.SIGINT)
        start.communicate(timeout=15)

    stopped = backend.run_store.get(run.run_id)
    assert stopped.status is Status.FAILED
    assert stopped.error == "The worker running this task stopped: its process was killed by SIGTERM."


SLOW_APP = """
import time
from itertools import pairwise
from datetime import timedelta
from datetime import timedelta

import taskbird

pool = taskbird.Pool("etl")


@pool.task(schedule=timedelta(seconds=1))
def slow():
    time.sleep(2.5)
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_start_skips_scheduled_runs_while_one_is_going(tmp_path):
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "demo"\n\n[tool.taskbird]\napp = "demo_app"\n')
    (tmp_path / "demo_app.py").write_text(SLOW_APP)
    backend = LocalBackend(tmp_path / ".taskbird")

    def runs():
        store = backend.run_store
        return [store.get(run_id) for run_id in store.list_ids(utcnow() - timedelta(hours=1))]

    env = {k: v for k, v in os.environ.items() if not k.startswith("TASKBIRD_")}
    start = subprocess.Popen(
        [sys.executable, "-m", "taskbird", "start", "--with-scheduler"],
        cwd=tmp_path,
        env=env,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_for(lambda: sum(run.status is Status.SUCCEEDED for run in runs()) >= 2)
    finally:
        start.send_signal(signal.SIGINT)
        _, stderr = start.communicate(timeout=15)
    assert start.returncode == 0, stderr

    found = runs()
    ran = [run for run in found if run.status is not Status.SKIPPED]
    skipped = [run for run in found if run.status is Status.SKIPPED]
    # About two of every three seconds are skipped, each for the run still going
    assert len(skipped) >= 2
    assert {run.blocked_by for run in skipped} <= {run.run_id for run in ran}
    # One at a time: each run started after the one before it finished
    finished = sorted((run for run in ran if run.finished_at), key=lambda run: run.started_at)
    assert all(a.finished_at <= b.started_at for a, b in pairwise(finished))
