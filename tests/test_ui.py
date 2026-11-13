import json

import taskbird
from taskbird import Status
from taskbird._scheduler import enqueue
from taskbird._worker import Worker


def test_ui_gets_a_run_by_id(pools, backend, ui):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest():
        raise RuntimeError("boom")

    run = enqueue(backend, pool, "ingest")
    Worker(backend, pool, pools).poll(timeout=0)

    response, body = ui(f"/api/runs/{run.run_id}")

    assert response.status == 200
    found = json.loads(body)["run"]
    assert (found["run_id"], found["task"], found["status"]) == (run.run_id, "ingest", "failed")
    assert "RuntimeError: boom" in found["error"]


def test_ui_unknown_run_names_the_target(ui):
    response, body = ui("/api/runs/019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d")

    assert response.status == 404
    assert json.loads(body)["error"] == "No run 019a6f3c-1d2e-7b4a-9c8d-0e1f2a3b4c5d on local."


def test_ui_cancels_a_queued_run(pools, backend, ui):
    pool = taskbird.Pool("etl")

    @pool.task()
    def ingest(): ...

    run = enqueue(backend, pool, "ingest")

    response, body = ui(f"/api/runs/{run.run_id}/cancel", "POST", {"target": "local"})
    assert response.status == 200
    assert json.loads(body)["run"]["status"] == "cancelled"
    assert backend.run_store.get(run.run_id).status is Status.CANCELLED

    response, body = ui(f"/api/runs/{run.run_id}/cancel", "POST", {})
    assert response.status == 409
    assert json.loads(body)["error"] == "It has already finished (cancelled)."
