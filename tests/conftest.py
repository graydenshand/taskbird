from datetime import UTC, datetime

import pytest

import ezup
from ezup._backend.local import LocalBackend


@pytest.fixture(autouse=True)
def pools():
    """Pools register themselves globally, so each test starts with none."""
    saved = list(ezup.POOLS)
    ezup.POOLS.clear()
    yield ezup.POOLS
    ezup.POOLS[:] = saved


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / ".ezup")


@pytest.fixture
def all_runs(backend):
    """Every run in the store, oldest first."""

    def all_runs():
        ids = backend.run_store.list_ids(datetime.fromtimestamp(0, UTC))
        return [backend.run_store.get(run_id) for run_id in ids]

    return all_runs
