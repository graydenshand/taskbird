import uuid
from datetime import UTC, datetime, timedelta

from taskbird._runs import run_id_floor, run_id_time, uuid7


def test_uuid7_is_a_version_7_rfc_uuid():
    u = uuid7()
    assert u.version == 7
    assert u.variant == uuid.RFC_4122


def test_uuid7_ids_sort_by_creation_order():
    # Thousands of ids land in the same millisecond, so this covers the counter too
    ids = [str(uuid7()) for _ in range(10_000)]
    assert ids == sorted(ids)
    assert len(set(ids)) == len(ids)


def test_uuid7_carries_its_creation_time():
    before = datetime.now(UTC) - timedelta(milliseconds=1)
    run_id = str(uuid7())
    after = datetime.now(UTC) + timedelta(milliseconds=1)
    assert before <= run_id_time(run_id) <= after
    assert run_id_floor(before) < run_id
