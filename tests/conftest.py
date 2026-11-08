from datetime import UTC, datetime

import pytest

import taskbird
from taskbird import Status
from taskbird._backend.local import LocalBackend
from taskbird._worker import Worker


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
