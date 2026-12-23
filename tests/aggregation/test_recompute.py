"""Recompute tests with the in-memory source and store of test_cycle."""

from argparse import Namespace
from dataclasses import replace
from datetime import date, datetime, timedelta

import pytest
from service.calculation import Observation
from service.configure import selected_datastreams, split_names
from service.cycle import run_cycle
from service.recompute import (
    Period,
    bound_instant,
    build_parser,
    period_reversed,
    run_recompute,
)
from service.run import print_datastream
from service.source import DatastreamInfo
from test_cycle import CET, FakeStore, at, config, sampled_source


class RecomputeStore(FakeStore):
    """FakeStore with what the recompute and the selection read."""

    def __init__(self, *args, busy=0, names=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.busy = busy  # attempts that find the lock taken
        self.names = names or {}
        self.pending_deletions = set()

    def try_lock(self):
        self.lock_calls.append("lock")
        if self.busy:
            self.busy -= 1
            return False
        return True

    def configuration(self, ds):
        return self.configs.get(ds)

    def all_configurations(self):
        return list(self.configs.values())

    def datastream_ids(self, names):
        return {name: self.names[name] for name in names if name in self.names}

    def delete_stale_results(self, ds, interval, start, end, keep):
        matching = {
            key
            for key, row in {**self.rows, **self.pending}.items()
            if key[0] == ds
            and key[1] == interval
            and row.bucket_start < end
            and (start is None or row.bucket_end > start)
            and row.bucket_start not in keep
        }
        self.pending_deletions.update(matching)
        return len(matching)

    def commit(self):
        super().commit()
        for key in self.pending_deletions:
            self.rows.pop(key, None)
        self.pending_deletions.clear()

    def rollback(self):
        super().rollback()
        self.pending_deletions.clear()


def correct(source, ds, instant, value):
    """Change the value of an observation in place."""
    source.data[ds] = [
        (
            (Observation(o.phenomenon_time, value), system_time)
            if o.phenomenon_time == instant
            else (o, system_time)
        )
        for o, system_time in source.data[ds]
    ]


def initialized_store(ds=20, hours=2):
    """Source and store after a first cycle at 12:05."""
    source = sampled_source(ds, hours)
    store = RecomputeStore([config(ds)], now=at(12, 5))
    run_cycle(store, source)
    return source, store


def recompute(store, source, ids, period=Period(), **kwargs):
    return run_recompute(
        store, source, ids, period, sleep=lambda seconds: None, **kwargs
    )


def test_recompute_rewrites_the_period_and_keeps_the_state():
    source, store = initialized_store()
    watermark = store.committed_watermark
    correct(source, 20, at(10, 10), 101.0)  # was 1.0
    correct(source, 20, at(11, 10), 107.0)  # was 7.0
    reports = recompute(
        store,
        source,
        [20],
        Period(at(11), at(11, 30), ("PT1H",)),
    )
    assert reports[0].error is None and reports[0].skipped is None
    assert reports[0].planned["PT1H"] == 1 and reports[0].planned["P1D"] == 0
    # (11:00, 12:00] overlaps the period, (10:00, 11:00] does not
    assert store.rows[(20, "PT1H", at(11))].sum_value == 57.0 + 100.0
    assert store.rows[(20, "PT1H", at(10))].sum_value == 21.0
    assert store.committed_watermark == watermark
    assert store.lock_calls[-2:] == ["lock", "unlock"]


@pytest.mark.parametrize(
    ("removed_before", "period", "removed_starts"),
    [
        (at(11), Period(at(10), at(11), ("PT1H",)), (at(10),)),
        (at(12), Period(intervals=("PT1H",)), (at(10), at(11))),
    ],
)
def test_recompute_removes_empty_buckets_after_domain_shrinks(
    removed_before, period, removed_starts
):
    source, store = initialized_store()
    source.data[20] = [
        (obs, system_time)
        for obs, system_time in source.data[20]
        if obs.phenomenon_time > removed_before
    ]
    report = recompute(store, source, [20], period)[0]
    assert report.error is None
    for start in removed_starts:
        assert (20, "PT1H", start) not in store.rows


def test_empty_bucket_cleanup_respects_period_interval_and_datastream(capsys):
    source, store = initialized_store()
    first = store.rows[(20, "PT1H", at(10))]
    second = store.rows[(20, "PT1H", at(11))]
    store.rows[(21, "PT1H", at(11))] = second
    store.rows[(20, "PT1H", at(12))] = replace(
        second, bucket_start=at(12), bucket_end=at(13), evaluated_until=at(13)
    )
    day = store.rows[(20, "P1D", at(0))]
    source.data[20] = [
        (obs, system_time)
        for obs, system_time in source.data[20]
        if obs.phenomenon_time <= at(11)
    ]
    report = recompute(
        store, source, [20], Period(at(11), at(12), ("PT1H",))
    )[0]
    assert report.error is None
    assert report.deleted == {"PT1H": 1}
    print_datastream(report, 0)
    assert "stale rows removed: 1" in capsys.readouterr().out
    assert (20, "PT1H", at(11)) not in store.rows
    assert store.rows[(20, "PT1H", at(10))] == first
    assert store.rows[(20, "PT1H", at(12))].bucket_start == at(12)
    assert store.rows[(21, "PT1H", at(11))] == second
    assert store.rows[(20, "P1D", at(0))] == day


def test_empty_bucket_cleanup_obeys_configured_domain_and_watermark():
    source, store = initialized_store()
    source.data[20] = []
    first = store.rows[(20, "PT1H", at(10))]
    store.rows[(20, "PT1H", at(9))] = replace(
        first, bucket_start=at(9), bucket_end=at(10), evaluated_until=at(10)
    )
    store.rows[(20, "PT1H", at(12))] = replace(
        first, bucket_start=at(12), bucket_end=at(13), evaluated_until=at(13)
    )
    store.configs[20] = replace(
        store.configs[20], start_time=at(10, 30), end_time=at(11, 30)
    )
    report = recompute(store, source, [20], Period(intervals=("PT1H",)))[0]
    assert report.error is None
    assert (20, "PT1H", at(10)) not in store.rows
    assert (20, "PT1H", at(11)) not in store.rows
    assert (20, "PT1H", at(9)) in store.rows
    assert (20, "PT1H", at(12)) in store.rows


def test_empty_bucket_test_only_leaves_existing_rows():
    source, store = initialized_store()
    source.data[20] = []
    before = dict(store.rows)
    report = recompute(store, source, [20], test_only=True)[0]
    assert report.error is None
    assert store.rows == before


def test_empty_bucket_cleanup_does_not_remove_rows_beyond_watermark():
    source, store = initialized_store()
    source.data[20] = []
    row = store.rows[(20, "PT1H", at(11))]
    store.rows[(20, "PT1H", at(13))] = replace(
        row, bucket_start=at(13), bucket_end=at(14), evaluated_until=at(14)
    )
    report = recompute(store, source, [20], Period(intervals=("PT1H",)))[0]
    assert report.error is None
    assert (20, "PT1H", at(13)) in store.rows


def test_cleanup_failure_rolls_back_deletions_and_upserts():
    source, store = initialized_store()
    before = dict(store.rows)
    source.data[20] = [
        (obs, system_time)
        for obs, system_time in source.data[20]
        if obs.phenomenon_time > at(11)
    ]
    correct(source, 20, at(11, 10), 107.0)
    delete = store.delete_stale_results

    def fail_after_deletion(ds, interval, start, end, keep):
        count = delete(ds, interval, start, end, keep)
        if interval == "P1D":
            raise RuntimeError("delete failed")
        return count

    store.delete_stale_results = fail_after_deletion
    report = recompute(
        store, source, [20], Period(intervals=("PT1H", "P1D"))
    )[0]
    assert "delete failed" in report.error
    assert store.rows == before


def test_recompute_without_period_takes_every_interval_of_the_datastream():
    source, store = initialized_store()
    correct(source, 20, at(10, 10), 101.0)
    reports = recompute(store, source, [20])
    assert reports[0].planned["PT10M"] == 0  # 10-minute series
    assert all(
        reports[0].planned[interval] >= 1
        for interval in ("PT1H", "P1D", "P7D", "P1M", "P1Y")
    )
    assert store.rows[(20, "PT1H", at(10))].sum_value == 121.0
    month = next(
        row
        for (ds, interval, start), row in store.rows.items()
        if ds == 20 and interval == "P1M"
    )
    assert month.sum_value == 78.0 + 100.0  # 1 + ... + 12, corrected


def test_a_skipped_interval_is_an_error_for_that_datastream():
    source, store = initialized_store()
    reports = recompute(store, source, [20], Period(intervals=("PT10M",)))
    assert "not aggregated for this Datastream: PT10M" in reports[0].error


def test_not_initialized_is_skipped_and_test_only_writes_nothing():
    source = sampled_source()
    store = RecomputeStore([config(20)], now=at(12, 5), watermark=at(12))
    reports = recompute(store, source, [20])
    assert reports[0].skipped and not store.rows

    source, store = initialized_store()
    calls = len(store.lock_calls)
    correct(source, 20, at(10, 10), 101.0)
    reports = recompute(store, source, [20], test_only=True)
    assert reports[0].results["PT1H"][0].sum_value == 121.0
    assert store.rows[(20, "PT1H", at(10))].sum_value == 21.0
    assert len(store.lock_calls) == calls  # no lock in test_only


def test_waits_for_the_lock_and_goes_on_after_a_failure():
    source, store = initialized_store()
    store.configs[21] = replace(config(21), initialized=True)  # no info: fails
    store.busy = 2
    sleeps = []
    reports = run_recompute(
        store,
        source,
        [21, 20],
        Period(intervals=("PT1H",)),
        sleep=sleeps.append,
        poll_seconds=5,
    )
    assert sleeps == [5, 5]
    assert reports[0].error and reports[1].error is None
    assert store.lock_calls[-4:] == ["lock", "unlock", "lock", "unlock"]


def test_event_series_recompute_up_to_the_reference():
    source, store = initialized_store()
    source.info[30] = DatastreamInfo(30, timedelta(minutes=1), 0)
    source.add(30, Observation(at(10, 15), 0.2), at(10, 16))
    event = replace(
        config(30, mode="event", reference_datastream_id=20),
        initialized=True,
    )
    store.configs[30] = event
    reports = recompute(store, source, [30], Period(intervals=("PT10M",)))
    assert reports[0].error is None
    assert reports[0].until == at(12)  # last observation of the reference
    assert store.rows[(30, "PT10M", at(10, 10))].sum_value == pytest.approx(
        0.2
    )
    assert store.rows[(30, "PT10M", at(10, 20))].sum_value == 0


def test_bounds_in_the_offset_of_the_configuration():
    assert bound_instant(date(2025, 1, 1), 60) == datetime(
        2025, 1, 1, tzinfo=CET
    )
    assert bound_instant(date(2025, 1, 31), 60, end=True) == datetime(
        2025, 2, 1, tzinfo=CET
    )
    assert bound_instant(datetime(2025, 1, 1, 6), 60) == datetime(
        2025, 1, 1, 6, tzinfo=CET
    )
    aware = datetime.fromisoformat("2025-01-01T06:00:00+00:00")
    assert bound_instant(aware, 60) == aware
    assert bound_instant(None, 60) is None


def test_command_line():
    parser = build_parser()
    args = parser.parse_args(
        [
            "--datastreams",
            "Ta_CAR,RH_CAR",
            "WT_BOL_PTC",
            "--datastream-id",
            "7",
            "--from",
            "2025-01-01",
            "--to",
            "2025-06-30T12:00:00+01:00",
            "--interval",
            "P1M",
            "P1Y",
        ]
    )
    assert args.datastream_id == [7]
    assert args.start == date(2025, 1, 1)
    assert args.end.tzinfo is not None
    assert args.interval == ["P1M", "P1Y"]
    with pytest.raises(SystemExit):
        parser.parse_args(["--all", "--from", "yesterday"])
    with pytest.raises(SystemExit):
        parser.parse_args(["--all", "--interval", "PT5M"])
    assert period_reversed(Period(date(2025, 2, 1), date(2025, 1, 1)))
    assert not period_reversed(Period(date(2025, 1, 1), date(2025, 1, 1)))


def test_selection_by_ids_names_and_all():
    store = RecomputeStore(
        [config(20), config(21), config(22, enabled=False)],
        now=at(12),
        names={"Ta_CAR": 21, "Praw_MAG": 99},
    )
    args = Namespace(
        datastream_id=[20, 21],
        datastreams=["Ta_CAR,Ta_XXX", "Praw_MAG"],
        all=False,
    )
    ids, problems = selected_datastreams(store, args)
    assert ids == [20, 21]
    assert problems == [
        "Ta_XXX: Datastream not found",
        "Praw_MAG: no configuration",
    ]
    ids, problems = selected_datastreams(
        store, Namespace(datastream_id=[], datastreams=[], all=True)
    )
    assert ids == [20, 21] and problems == []  # enabled only
    assert split_names([" a, b", "b", "c,"]) == ["a", "b", "c"]
