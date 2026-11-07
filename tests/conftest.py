from datetime import UTC, datetime

import pytest

import taskbird
from taskbird._backend.local import LocalBackend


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
