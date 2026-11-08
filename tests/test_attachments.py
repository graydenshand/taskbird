import io
import threading
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer

import pytest

import taskbird
from taskbird import Status
from taskbird._attachments import check_attachment_name
from taskbird._scheduler import enqueue
from taskbird._ui import App, make_handler
from taskbird._worker import Worker
from taskbird.cli import Project


@pytest.fixture
def run_task(backend, pools, all_runs):
    """Define `func` as a task, run it once, and return its run."""

    def run_task(func):
        pool = taskbird.Pool("default")
        pool.task()(func)
        enqueue(backend, pool, func.__name__)
        Worker(backend, pool, pools).poll(timeout=0)
        [run] = all_runs()
        return run

    return run_task


def read(backend, run_id, name):
    with backend.run_store.open_attachment(run_id, name) as f:
        return f.read()


def test_attach_path_bytes_and_file_object(backend, run_task, tmp_path):
    (tmp_path / "report.txt").write_text("hello")

    def make_files():
        assert taskbird.attach(tmp_path / "report.txt") == "report.txt"
        taskbird.attach(str(tmp_path / "report.txt"), name="renamed.txt")
        taskbird.attach(b"a,b\n1,2\n", name="data.csv")
        buffer = io.BytesIO()
        buffer.write(b"\x89PNG...")  # left at its end, as savefig would
        taskbird.attach(buffer, name="plot.png")

    run = run_task(make_files)

    assert run.status is Status.SUCCEEDED
    store = backend.run_store
    assert [(a.name, a.size) for a in store.list_attachments(run.run_id)] == [
        ("data.csv", 8),
        ("plot.png", 7),
        ("renamed.txt", 5),
        ("report.txt", 5),
    ]
    assert read(backend, run.run_id, "data.csv") == b"a,b\n1,2\n"
    assert read(backend, run.run_id, "plot.png") == b"\x89PNG..."
    assert store.open_attachment(run.run_id, "missing.txt") is None


def test_attaching_a_name_again_replaces_it(backend, run_task):
    def twice():
        taskbird.attach(b"first", name="out.txt")
        taskbird.attach(b"second", name="out.txt")

    run = run_task(twice)

    assert [a.name for a in backend.run_store.list_attachments(run.run_id)] == ["out.txt"]
    assert read(backend, run.run_id, "out.txt") == b"second"


def test_attachments_are_kept_when_the_task_fails_later(backend, run_task):
    def fails():
        taskbird.attach(b"partial", name="partial.csv")
        raise RuntimeError("boom")

    run = run_task(fails)

    assert run.status is Status.FAILED
    assert read(backend, run.run_id, "partial.csv") == b"partial"


def test_attach_errors_fail_the_run(backend, run_task):
    def bad():
        taskbird.attach(b"data")  # no name

    run = run_task(bad)

    assert run.status is Status.FAILED
    assert "Pass a name" in run.error


def test_attach_outside_a_run():
    with pytest.raises(RuntimeError, match="only works inside a task"):
        taskbird.attach(b"data", name="x.txt")


@pytest.mark.parametrize("name", ["report.pdf", "Q3 report (final).xlsx", "a", "_x-1.tar.gz"])
def test_good_names(name):
    assert check_attachment_name(name) == name


@pytest.mark.parametrize("name", ["", ".", "..", ".hidden", "a/b", "../x", " x", "x ", "a\\b", "a\nb", "x" * 201])
def test_bad_names(name):
    with pytest.raises(ValueError):
        check_attachment_name(name)


@pytest.fixture
def ui(tmp_path, pools):
    """A running UI server for a local project in tmp_path, and a function to GET from it."""
    project = Project(root=tmp_path, app="app", name=None, pools=pools, backend_name="local")
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(App(project), set()))
    port = server.server_address[1]
    server.RequestHandlerClass = make_handler(App(project), {f"127.0.0.1:{port}"})
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def get(path):
        conn = HTTPConnection("127.0.0.1", port)
        conn.request("GET", path)
        response = conn.getresponse()
        return response, response.read()

    yield get
    server.shutdown()
    server.server_close()


def test_ui_lists_and_downloads_attachments(run_task, ui):
    run = run_task(lambda: taskbird.attach(b"<script>alert(1)</script>", name="page (1).html"))

    response, body = ui(f"/api/runs/{run.run_id}/attachments")
    assert response.status == 200
    assert b'"name": "page (1).html"' in body

    response, body = ui(f"/api/runs/{run.run_id}/attachments/page%20%281%29.html")
    assert response.status == 200
    assert body == b"<script>alert(1)</script>"
    # Downloaded, never rendered on the UI's origin
    assert response.getheader("Content-Type") == "application/octet-stream"
    assert response.getheader("Content-Disposition") == "attachment; filename*=UTF-8''page%20%281%29.html"
    assert response.getheader("X-Content-Type-Options") == "nosniff"


@pytest.mark.parametrize("name", ["missing.txt", "..", "%2E%2E", ".hidden"])
def test_ui_missing_or_bad_attachment(run_task, ui, name):
    run = run_task(lambda: None)

    response, _ = ui(f"/api/runs/{run.run_id}/attachments/{name}")

    assert response.status == 404
