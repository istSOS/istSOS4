"""Store tests against a real database with the aggregation schema.

Set AGGREGATION_SERVICE_TEST_DSN (e.g. postgresql://postgres:***@localhost:45432/istsos);
without it these tests are skipped. They need at least one Datastream and run
in a transaction that is rolled back: nothing is left in the database.
"""

import os
from datetime import datetime, timedelta, timezone

import pytest
from service.buckets import Bucket
from service.calculation import BucketResult
from service.recompute import Period, recompute_datastream
from service.store import Store
from test_cycle import config, sampled_source

DSN = os.environ.get("AGGREGATION_SERVICE_TEST_DSN")
pytestmark = pytest.mark.skipif(
    not DSN, reason="AGGREGATION_SERVICE_TEST_DSN not set"
)
CET = timezone(timedelta(hours=1))


@pytest.fixture
def store():
    store = Store.connect(DSN)
    try:
        yield store
    finally:
        store.rollback()
        store.close()


@pytest.fixture
def datastream_id(store):
    rows = store.query_rows(
        'SELECT id FROM sensorthings."Datastream" ORDER BY id LIMIT 1'
    )
    if not rows:
        pytest.skip("No Datastream in the database")
    store.query_rows(
        "DELETE FROM aggregation.datastream_configuration WHERE datastream_id = %s RETURNING id",
        (rows[0]["id"],),
    )
    return rows[0]["id"]


def at(hour, minute=0, day=25):
    return datetime(2026, 11, day, hour, minute, tzinfo=CET)


def result(bucket, sum_value=10.0, evaluated_until=None):
    return BucketResult(
        bucket_start=bucket.start,
        bucket_end=bucket.end,
        evaluated_until=evaluated_until or bucket.end,
        count_total=6,
        count_numeric=5,
        count_accepted=4,
        count_value=4,
        sum_value=sum_value,
        min_value=1.0,
        max_value=4.0,
        avg_value=sum_value / 4,
        expected_count=6,
        coverage=4 / 6,
        max_gap=2,
        result_quality=3,
        constraint_count=0,
    )


def test_database_now_is_whole_seconds(store):
    assert store.database_now().microsecond == 0


def test_configuration_round_trip(store, datastream_id):
    store.query_rows(
        "INSERT INTO aggregation.datastream_configuration (datastream_id, min_input_quality, min_coverage) "
        "VALUES (%s, 3, 0.8) RETURNING id",
        (datastream_id,),
    )
    config = store.configuration(datastream_id)
    assert config.min_input_quality == 3 and config.min_coverage == 0.8
    assert config.missing_values == (-999.9,)
    assert config.mode == "sampled" and not config.initialized
    assert datastream_id in [
        c.datastream_id for c in store.enabled_configurations()
    ]
    store.mark_initialized([datastream_id])
    assert store.configuration(datastream_id).initialized


def test_datastream_ids_by_name(store, datastream_id):
    name = store.query_rows(
        'SELECT name FROM sensorthings."Datastream" WHERE id = %s',
        (datastream_id,),
    )[0]["name"]
    assert store.datastream_ids([name, "NO_SUCH_NAME"]) == {
        name: datastream_id
    }


def test_watermark(store):
    store.save_watermark(at(10))
    assert store.watermark() == at(10)


def test_upsert_inserts_then_replaces(store, datastream_id):
    bucket = Bucket(at(10), at(11))
    assert (
        store.upsert_results(
            datastream_id, "PT1H", [result(bucket, evaluated_until=at(10, 30))]
        )
        == 1
    )
    first = store.row_info(datastream_id, [("PT1H", bucket.start)])[
        ("PT1H", bucket.start)
    ]
    assert not first.final
    store.upsert_results(
        datastream_id, "PT1H", [result(bucket, sum_value=20.0)]
    )
    rows = store.query_rows(
        "SELECT sum_value, evaluated_until, calculated_at FROM aggregation.observations_1hour "
        "WHERE datastream_id = %s",
        (datastream_id,),
    )
    assert len(rows) == 1
    assert rows[0]["sum_value"] == 20.0
    assert rows[0]["evaluated_until"] == at(11)
    assert rows[0]["calculated_at"] >= first.calculated_at


def test_row_info_missing_rows(store, datastream_id):
    assert store.row_info(datastream_id, [("P1M", at(0, day=1))]) == {}


def test_frontiers(store, datastream_id):
    store.upsert_results(
        datastream_id,
        "PT10M",
        [
            result(Bucket(at(10), at(10, 10))),
            result(Bucket(at(10, 10), at(10, 20))),
            # provisional: does not move the frontier
            result(Bucket(at(10, 20), at(10, 30)), evaluated_until=at(10, 25)),
        ],
    )
    frontiers = store.frontiers(datastream_id)
    assert frontiers["PT10M"] == at(10, 20)
    assert frontiers["P1D"] is None


def test_empty_upsert(store, datastream_id):
    assert store.upsert_results(datastream_id, "P1D", []) == 0


def test_delete_stale_results_respects_bounds_and_kept_starts(store, datastream_id):
    buckets = [Bucket(at(hour), at(hour + 1)) for hour in (10, 11, 12)]
    store.upsert_results(datastream_id, "PT1H", [result(b) for b in buckets])
    assert store.delete_stale_results(
        datastream_id, "PT1H", at(10), at(12), [at(11)]
    ) == 1
    keys = [("PT1H", b.start) for b in buckets]
    assert set(store.row_info(datastream_id, keys)) == set(keys[1:])
    assert store.delete_stale_results(
        datastream_id, "PT1H", at(11), at(12), []
    ) == 1
    assert set(store.row_info(datastream_id, keys)) == {keys[2]}


def test_recompute_removes_stale_and_rewrites_live_bucket(store, datastream_id):
    source = sampled_source(datastream_id)
    source.data[datastream_id] = [
        (obs, system_time)
        for obs, system_time in source.data[datastream_id]
        if obs.phenomenon_time > at(11)
    ]
    buckets = [Bucket(at(hour), at(hour + 1)) for hour in (10, 11)]
    store.upsert_results(datastream_id, "PT1H", [result(b) for b in buckets])
    report = recompute_datastream(
        store,
        source,
        config(datastream_id, initialized=True),
        at(12, 5),
        Period(at(10), at(12), ("PT1H",)),
        False,
    )
    assert report.deleted == {"PT1H": 1}
    rows = store.query_rows(
        "SELECT bucket_start, sum_value FROM aggregation.observations_1hour "
        "WHERE datastream_id = %s AND bucket_start >= %s AND bucket_start < %s",
        (datastream_id, at(10), at(12)),
    )
    assert rows == [{"bucket_start": at(11), "sum_value": 57.0}]


def test_cycle_lock_is_exclusive_between_connections():
    first = Store.connect(DSN)
    second = Store.connect(DSN)
    try:
        assert first.try_lock()
        assert not second.try_lock()
        first.unlock()
        assert second.try_lock()
        second.unlock()
    finally:
        first.close()
        second.close()


def test_closing_the_connection_releases_the_lock():
    first = Store.connect(DSN)
    assert first.try_lock()
    first.close()
    second = Store.connect(DSN)
    try:
        assert second.try_lock()
        second.unlock()
    finally:
        second.close()
