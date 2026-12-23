"""Worker tests with projected observations supplied by a test double."""

from dataclasses import replace
from datetime import timedelta

import pytest
from service import cycle
from service.calculation import Observation
from service.recompute import Period, run_recompute
from service.source import DatastreamInfo
from test_cycle import FakeSource, FakeStore, at, config, sampled_source
from test_recompute import RecomputeStore

VIRTUAL = {
    "sources": [{"alias": "T", "datastreamId": 1}, {"alias": "P", "datastreamId": 2}],
    "expressions": [{"validFrom": None, "validTo": None, "expression": "T + P"}],
}
NEW = {
    **VIRTUAL,
    "sources": list(reversed(VIRTUAL["sources"])),
}


def virtual_source(ds=20):
    source = FakeSource()
    source.info[ds] = DatastreamInfo(ds, timedelta(minutes=1), 1, VIRTUAL)
    for minute in range(1, 61):
        time = at(10) + timedelta(minutes=minute)
        value = minute if minute % 10 == 0 else None
        source.add(
            ds, Observation(time, value, 15 if value is not None else None), time
        )
    return source


def fail_on_versioned_read(*args, **kwargs):
    pytest.fail("A virtual Datastream cannot use the systemTimeValidity filter")


@pytest.mark.parametrize("reject_one", [False, True])
def test_virtual_hour_uses_existing_quality_and_coverage(reject_one):
    source = virtual_source()
    source.changed_observations = fail_on_versioned_read
    if reject_one:
        time = at(11)
        source.data[20][-1] = (Observation(time, 60, None), time)
    store = FakeStore(
        [
            config(
                20,
                initialized=True,
                ignore_quality=False,
                min_input_quality=3,
                start_time=at(10),
            )
        ],
        now=at(11),
        watermark=at(10, 30),
    )
    store.definitions[20] = VIRTUAL

    report = cycle.run_cycle(
        store, source, changes=cycle.ChangeDetection(versioning=True)
    )

    assert report.ok and report.watermark_saved
    hour = store.rows[20, "PT1H", at(10)]
    assert (hour.count_total, hour.count_numeric, hour.expected_count) == (60, 6, 60)
    assert hour.count_accepted == (5 if reject_one else 6)
    assert hour.coverage == pytest.approx(hour.count_accepted / 60)
    assert hour.avg_value == (30.0 if reject_one else 35.0)


@pytest.mark.parametrize("when", ["read", "calculate", "before_write"])
def test_definition_changes_discard_results_and_next_cycle_retries(monkeypatch, when):
    source = virtual_source()
    store = FakeStore([config(20, start_time=at(10))], now=at(11))
    store.definitions[20] = VIRTUAL
    assert cycle.run_cycle(store, source).ok
    old_rows, old_watermark = dict(store.rows), store.watermark()
    store.now = at(11, 5)
    source.add(20, Observation(at(11, 1), 123, 15), at(11, 2))

    def change_then(method):
        def after_change(*args, **kwargs):
            store.definitions[20] = NEW
            return method(*args, **kwargs)

        return after_change

    with monkeypatch.context() as during:
        if when == "read":
            during.setattr(source, "observations", change_then(source.observations))
        elif when == "calculate":
            during.setattr(
                cycle, "calculate_bucket", change_then(cycle.calculate_bucket)
            )
        else:
            during.setattr(
                store, "virtual_definition", change_then(store.virtual_definition)
            )
        report = cycle.run_cycle(store, source)

    assert "changed during calculation" in report.datastreams[0].error
    assert store.rows == old_rows
    assert not store.pending and store.watermark() == old_watermark

    # The ordinary scheduler retries with the definition now returned by the API.
    source.info[20] = replace(source.info[20], virtual_definition=NEW)
    assert cycle.run_cycle(store, source).watermark_saved
    assert store.rows[20, "PT1H", at(11)].sum_value == 123


def test_event_calculation_checks_virtual_reference_definition(monkeypatch):
    source = sampled_source()
    store = FakeStore(
        [config(20, mode="event", reference_datastream_id=21)], now=at(12)
    )
    store.definitions[21] = VIRTUAL
    source.add(21, Observation(at(12), None), at(12))
    original = source.last_observation_time

    def last_observation_time(ds, until, *, virtual):
        assert virtual
        store.definitions[ds] = NEW
        return original(ds, until, virtual=virtual)

    monkeypatch.setattr(source, "last_observation_time", last_observation_time)
    report = cycle.run_cycle(store, source)
    assert "Datastream 21 changed" in report.datastreams[0].error
    assert not store.rows and not report.watermark_saved


def test_manual_recompute_checks_definition_and_retains_history(monkeypatch):
    source = virtual_source()
    store = RecomputeStore([config(20, start_time=at(10))], now=at(11))
    store.definitions[20] = VIRTUAL
    assert cycle.run_cycle(store, source).ok
    old = dict(store.rows)
    period = Period(at(10), at(11), ("PT1H",))

    def change_at_lock(ds, *, lock=False):
        assert lock
        return NEW

    with monkeypatch.context() as during:
        during.setattr(store, "virtual_definition", change_at_lock)
        report = run_recompute(store, source, [20], period)[0]
    assert "changed during calculation" in report.error and store.rows == old

    source.info[20] = replace(source.info[20], virtual_definition=NEW)
    store.definitions[20] = NEW
    assert run_recompute(store, source, [20], period)[0].error is None
    assert store.rows == old


def test_empty_virtual_collection_has_no_buckets():
    source = virtual_source()
    source.data.clear()
    store = FakeStore([config(20)], now=at(11))
    store.definitions[20] = VIRTUAL
    assert cycle.run_cycle(store, source).ok
    assert not store.rows
