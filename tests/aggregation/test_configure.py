import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from service.buckets import Bucket
from service.configure import build_parser, run
from service.store import Store
from test_store import result

CET = timezone(timedelta(hours=1))


def parse(*argv):
    return build_parser().parse_args(list(argv))


def test_commands():
    assert parse("list").command == "list"
    assert parse(
        "remove", "--datastream-id", "7", "--with-results"
    ).with_results
    assert parse("reset", "--datastream-id", "7", "--watermark").watermark
    reset = parse(
        "reset", "--datastream-id", "7", "12", "--datastreams", "Ta_CAR,RH_CAR"
    )
    assert reset.datastream_id == [7, 12]
    assert reset.datastreams == ["Ta_CAR,RH_CAR"]
    with pytest.raises(SystemExit):
        parse("add", "--datastream-id", "7", "--min-input-quality", "0")


DSN = os.environ.get("AGGREGATION_SERVICE_TEST_DSN")
needs_db = pytest.mark.skipif(
    not DSN, reason="AGGREGATION_SERVICE_TEST_DSN not set"
)


class NoCommitStore(Store):
    """The CLI commits; in tests every change must be rolled back."""

    def commit(self):
        pass


@pytest.fixture
def store():
    store = NoCommitStore.connect(DSN)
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
    store.delete_configuration(rows[0]["id"])
    return rows[0]["id"]


@needs_db
def test_list_reset_remove(store, datastream_id, capsys):
    ds = str(datastream_id)
    store.query_rows(
        "INSERT INTO aggregation.datastream_configuration (datastream_id, min_input_quality, min_coverage) "
        "VALUES (%s, 0, 0.8) RETURNING id",
        (datastream_id,),
    )
    assert store.configuration(datastream_id).min_coverage == 0.8

    bucket = Bucket(
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    store.upsert_results(datastream_id, "PT1H", [result(bucket)])
    store.mark_initialized([datastream_id])

    run(parse("list"), store)
    assert f"datastream {datastream_id}" in capsys.readouterr().out

    assert run(parse("reset", "--datastream-id", ds), store) == 0
    assert store.result_counts(datastream_id)["PT1H"] == 0
    assert not store.configuration(datastream_id).initialized

    assert run(parse("remove", "--datastream-id", ds), store) == 0
    assert store.configuration(datastream_id) is None
    assert run(parse("remove", "--datastream-id", ds), store) == 1


@needs_db
def test_delete_results_in_a_range(store, datastream_id):
    day = lambda d: datetime(2026, 11, d, tzinfo=CET)
    store.upsert_results(
        datastream_id,
        "P1D",
        [result(Bucket(day(d), day(d + 1))) for d in (20, 21, 22, 23)],
    )
    deleted = store.delete_results(
        datastream_id,
        ["P1D"],
        start=day(21) + timedelta(hours=12),
        end=day(22) + timedelta(hours=1),
    )
    assert deleted == {"P1D": 2}  # buckets of 21 and 22
    assert store.result_counts(datastream_id)["P1D"] == 2


@needs_db
def test_reset_by_name_and_refusal(store, datastream_id, capsys):
    name = store.query_rows(
        'SELECT name FROM sensorthings."Datastream" WHERE id = %s',
        (datastream_id,),
    )[0]["name"]
    store.query_rows(
        "INSERT INTO aggregation.datastream_configuration (datastream_id, min_input_quality) "
        "VALUES (%s, 0) RETURNING id",
        (datastream_id,),
    )
    store.mark_initialized([datastream_id])
    bucket = Bucket(
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    store.upsert_results(datastream_id, "PT1H", [result(bucket)])

    # an unknown name: nothing is reset
    assert (
        run(parse("reset", "--datastreams", f"{name},NO_SUCH_NAME"), store)
        == 1
    )
    assert "NO_SUCH_NAME: Datastream not found" in capsys.readouterr().err
    assert store.result_counts(datastream_id)["PT1H"] == 1

    assert run(parse("reset", "--datastreams", name), store) == 0
    assert store.result_counts(datastream_id)["PT1H"] == 0
    assert not store.configuration(datastream_id).initialized


@needs_db
def test_reset_refuses_ambiguous_datastream_name(store, datastream_id, capsys):
    name = "reset-test-" + uuid4().hex
    rows = store.query_rows(
        """
        INSERT INTO sensorthings."Datastream"
            (name, description, "unitOfMeasurement", "observationType",
             thing_id, sensor_id, observedproperty_id)
        SELECT requested.name, source.description, source."unitOfMeasurement",
               source."observationType", source.thing_id, source.sensor_id,
               source.observedproperty_id
        FROM sensorthings."Datastream" AS source
        CROSS JOIN (VALUES (%s), (%s), (%s)) AS requested(name)
        WHERE source.id = %s
        ON CONFLICT DO NOTHING
        RETURNING id, name
        """,
        (name, name, f"{name}-unique", datastream_id),
    )
    duplicate_ids = sorted(row["id"] for row in rows if row["name"] == name)
    if len(duplicate_ids) < 2:
        pytest.skip("Datastream names are unique in this database")
    unique_id = next(row["id"] for row in rows if row["name"] != name)
    all_ids = [*duplicate_ids, unique_id]
    store.query_rows(
        """
        INSERT INTO aggregation.datastream_configuration
            (datastream_id, min_input_quality)
        SELECT unnest(%s::bigint[]), 0
        RETURNING id
        """,
        (all_ids,),
    )
    store.mark_initialized(all_ids)
    bucket = Bucket(
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    for ds in all_ids:
        store.upsert_results(ds, "PT1H", [result(bucket)])

    status = run(
        parse(
            "reset", "--datastreams", name, "--datastream-id", str(unique_id)
        ),
        store,
    )
    assert [store.result_counts(ds)["PT1H"] for ds in all_ids] == [1, 1, 1]
    assert all(store.configuration(ds).initialized for ds in all_ids)
    assert status == 1
    error = capsys.readouterr().err
    assert f"{name}: multiple Datastreams match" in error
    assert ", ".join(map(str, duplicate_ids)) in error
    assert "--datastream-id" in error

    assert (
        run(parse("reset", "--datastream-id", str(duplicate_ids[0])), store)
        == 0
    )
    assert [store.result_counts(ds)["PT1H"] for ds in all_ids] == [0, 1, 1]
    assert not store.configuration(duplicate_ids[0]).initialized
