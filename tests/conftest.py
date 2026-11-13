import json
import threading
from datetime import UTC, datetime
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer

import pytest

import taskbird
from taskbird import Status
from taskbird._backend.local import LocalBackend
from taskbird._ui import App, make_handler
from taskbird._worker import Worker
from taskbird.cli import Project


@pytest.fixture(autouse=True)
def pools():
    """Pools register themselves globally, so each test starts with none."""
    saved = list(taskbird.POOLS)
    taskbird.POOLS.clear()
    yield taskbird.POOLS
    taskbird.POOLS[:] = saved


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / ".taskbird")


@pytest.fixture
def all_runs(backend):
    """Every run in the store, oldest first."""

    def all_runs():
        ids = backend.run_store.list_ids(datetime.fromtimestamp(0, UTC))
        return [backend.run_store.get(run_id) for run_id in ids]

    return all_runs


@pytest.fixture
def drain(backend, pools, all_runs):
    """Run every pool's worker until no runs are left queued."""

    def drain():
        workers = [Worker(backend, pool, pools) for pool in pools]
        for _ in range(100):
            if all(run.status is not Status.QUEUED for run in all_runs()):
                return
            for worker in workers:
                worker.poll(timeout=0)
        raise AssertionError("runs are still queued after 100 rounds")

    return drain


@pytest.fixture
def ui(tmp_path, pools):
    """A running UI server for a local project in tmp_path, and a function to request from it (GET by default)."""
    project = Project(root=tmp_path, app="app", name=None, pools=pools)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(App(project), set()))
    port = server.server_address[1]
    server.RequestHandlerClass = make_handler(App(project), {f"127.0.0.1:{port}"})
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def get(path, method="GET", json_body=None):
        conn = HTTPConnection("127.0.0.1", port)
        if json_body is None:
            conn.request(method, path)
        else:
            conn.request(method, path, json.dumps(json_body), {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response, response.read()

    yield get
    server.shutdown()
    server.server_close()
