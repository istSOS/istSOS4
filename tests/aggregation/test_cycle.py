"""Cycle tests with an in-memory source and store (no API, no database)."""

import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from service.buckets import INTERVALS, Bucket
from service.calculation import CalculationSettings, Observation
from service.cycle import (
    ChangeDetection,
    change_window_start,
    compute_plan,
    read_windows,
    run_cycle,
)
from service.planning import Plan, RowInfo
from service.source import DatastreamInfo
from service.store import Configuration

CET = timezone(timedelta(hours=1))
TEN = timedelta(minutes=10)


def at(hour, minute=0, day=25):
    return datetime(2026, 11, day, hour, minute, tzinfo=CET)


def config(datastream_id, **overrides):
    values = dict(
        id=datastream_id,
        datastream_id=datastream_id,
        enabled=True,
        mode="sampled",
        reference_datastream_id=None,
        ignore_quality=True,
        min_input_quality=0,
        force_quality=None,
        min_coverage=None,
        max_consecutive_missing=None,
        boundary_mode="right_closed",
        label="right",
        utc_offset_minutes=60,
        start_time=None,
        end_time=None,
        missing_values=(-999.9,),
        initialized=False,
    )
    values.update(overrides)
    return Configuration(**values)


class FakeSource:
    def __init__(self):
        self.data = {}  # ds -> list of (Observation, system_time)
        self.info = {}
        self.reads = 0

    def add(self, ds, observation, system_time):
        self.data.setdefault(ds, []).append((observation, system_time))

    def datastream_info(self, ds):
        return self.info[ds]

    def observations(self, ds, first, last):
        self.reads += 1
        return [
            o
            for o, system_time in self.data.get(ds, [])
            if first <= o.phenomenon_time <= last
        ]

    def changed_observations(self, ds, since, until):
        return [o for o, s in self.data.get(ds, []) if since < s <= until]

    def first_observation_time(self, ds):
        times = [o.phenomenon_time for o, system_time in self.data.get(ds, [])]
        return min(times) if times else None

    def last_observation_time(self, ds, until=None):
        times = [
            o.phenomenon_time
            for o, system_time in self.data.get(ds, [])
            if until is None or o.phenomenon_time <= until
        ]
        return max(times) if times else None


class FakeStore:
    """Committed and pending state, like a database transaction."""

    def __init__(self, configurations, now, watermark=None):
        self.now = now
        self.configs = {c.datastream_id: c for c in configurations}
        self.rows = {}  # (ds, interval, start) -> BucketResult, committed
        self.pending = {}
        self.committed_watermark = watermark
        self.pending_watermark = None
        self.pending_initialized = []
        self.pending_datastream_watermarks = {}
        self.commits = 0
        self.locked_elsewhere = False
        self.lock_calls = []

    def try_lock(self):
        self.lock_calls.append("lock")
        return not self.locked_elsewhere

    def unlock(self):
        self.lock_calls.append("unlock")

    def database_now(self):
        return self.now

    def watermark(self):
        return self.committed_watermark

    def enabled_configurations(self):
        return [c for c in self.configs.values() if c.enabled]

    def row_info(self, ds, keys):
        found = {}
        for interval, start in keys:
            row = self.rows.get((ds, interval, start))
            if row:
                found[(interval, start)] = RowInfo(
                    row.bucket_end, row.evaluated_until, self.now
                )
        return found

    def frontiers(self, ds):
        result = {}
        for (d, interval, start), row in self.rows.items():
            if d == ds and row.evaluated_until == row.bucket_end:
                result[interval] = max(
                    result.get(interval, row.bucket_end), row.bucket_end
                )
        return result

    def upsert_results(self, ds, interval, results):
        for r in results:
            self.pending[(ds, interval, r.bucket_start)] = r
        return len(results)

    def mark_initialized(self, ids):
        self.pending_initialized.extend(ids)

    def save_watermark(self, watermark):
        self.pending_watermark = watermark

    def save_datastream_watermark(self, ds, watermark):
        self.pending_datastream_watermarks[ds] = watermark

    def commit(self):
        self.commits += 1
        self.rows.update(self.pending)
        self.pending = {}
        for ds in self.pending_initialized:
            self.configs[ds] = replace(self.configs[ds], initialized=True)
        self.pending_initialized = []
        for ds, watermark in self.pending_datastream_watermarks.items():
            self.configs[ds] = replace(self.configs[ds], watermark=watermark)
        self.pending_datastream_watermarks = {}
        if self.pending_watermark is not None:
            self.committed_watermark = self.pending_watermark
            self.pending_watermark = None

    def rollback(self):
        self.pending = {}
        self.pending_initialized = []
        self.pending_watermark = None
        self.pending_datastream_watermarks = {}

    def count(self, ds, interval):
        return sum(1 for d, i, start in self.rows if d == ds and i == interval)


def sampled_source(ds=20, hours=2):
    source = FakeSource()
    source.info[ds] = DatastreamInfo(ds, TEN, 0)
    for k in range(1, hours * 6 + 1):
        t = at(10) + TEN * k
        source.add(ds, Observation(t, float(k)), t + timedelta(seconds=30))
    return source


def test_first_cycle_test_only_writes_nothing():
    source = sampled_source()
    store = FakeStore([config(20)], now=at(12, 5))
    report = run_cycle(store, source, test_only=True)
    ds = report.datastreams[0]
    assert ds.error is None and ds.initial
    # a 10-minute series is not aggregated on 10 minutes
    assert ds.written["PT10M"] == 0 and ds.written["PT1H"] == 2
    assert ds.results["PT1H"][0].count_value == 6
    assert store.rows == {} and store.committed_watermark is None
    assert not report.watermark_saved


def test_first_cycle_writes_results_watermark_and_initialized():
    source = sampled_source()
    store = FakeStore([config(20)], now=at(12, 5))
    report = run_cycle(store, source)
    assert report.ok and report.watermark_saved
    assert store.count(20, "PT10M") == 0  # 10-minute series: from 1 hour
    assert store.count(20, "PT1H") == 2
    assert store.count(20, "P1D") == 1 and store.count(20, "P1Y") == 1
    assert store.committed_watermark == at(12, 5)
    assert store.configs[20].initialized
    day = store.rows[(20, "P1D", at(0))]
    assert day.provisional and day.evaluated_until == at(12, 5)


def test_second_cycle_is_incremental():
    source = sampled_source()
    store = FakeStore([config(20)], now=at(12, 5))
    run_cycle(store, source)
    # a new observation at 12:10, written at 12:10:30; next cycle at 12:15
    source.add(
        20,
        Observation(at(12, 10), 99.0),
        at(
            12,
            10,
        )
        + timedelta(seconds=30),
    )
    store.now = at(12, 15)
    report = run_cycle(store, source)
    ds = report.datastreams[0]
    assert not ds.initial
    assert ds.planned["PT10M"] == 0  # not aggregated for a 10-minute series
    assert ds.planned["PT1H"] == 1  # (12:00, 13:00]
    assert ds.planned["P1M"] == 0  # month already computed today
    assert store.rows[(20, "PT1H", at(12))].sum_value == 99.0
    assert store.committed_watermark == at(12, 15)


NO_VERSIONING = ChangeDetection(versioning=False)


def correct(source, ds, instant, value):
    """Change the value of an observation in place, as without versioning."""
    source.data[ds] = [
        (
            (Observation(o.phenomenon_time, value), system_time)
            if o.phenomenon_time == instant
            else (o, system_time)
        )
        for o, system_time in source.data[ds]
    ]


def test_without_versioning_a_correction_in_the_window_is_recalculated():
    source = sampled_source()
    store = FakeStore([config(20)], now=at(12, 5))
    run_cycle(store, source, changes=NO_VERSIONING)
    assert store.rows[(20, "PT1H", at(10))].sum_value == 21.0  # 1 + ... + 6
    correct(source, 20, at(10, 10), 101.0)  # was 1.0
    store.now = at(12, 15)
    report = run_cycle(store, source, changes=NO_VERSIONING)
    assert report.ok and not report.datastreams[0].initial
    assert store.rows[(20, "PT1H", at(10))].sum_value == 121.0


def test_with_versioning_only_new_versions_are_read():
    source = sampled_source()
    store = FakeStore([config(20)], now=at(12, 5))
    run_cycle(store, source)
    # changed in place, with no new version: the versioned read does not see it
    correct(source, 20, at(10, 10), 101.0)
    store.now = at(12, 15)
    run_cycle(store, source)
    assert store.rows[(20, "PT1H", at(10))].sum_value == 21.0


def test_without_versioning_older_changes_wait_for_the_daily_window():
    source = sampled_source()
    store = FakeStore([config(20)], now=at(12, 5))
    run_cycle(store, source, changes=NO_VERSIONING)
    correct(source, 20, at(10, 10), 101.0)
    short = ChangeDetection(
        versioning=False,
        lookback=timedelta(hours=1),
        daily_lookback=timedelta(days=2),
    )
    store.now = at(12, 15)
    run_cycle(store, source, changes=short)  # window from 11:05
    assert store.rows[(20, "PT1H", at(10))].sum_value == 21.0
    store.now = at(0, 5, day=26)  # first cycle of the day
    run_cycle(store, source, changes=short)
    assert store.rows[(20, "PT1H", at(10))].sum_value == 121.0


def test_change_window_follows_the_day_of_the_configuration():
    changes = ChangeDetection(
        versioning=False,
        lookback=timedelta(hours=6),
        daily_lookback=timedelta(days=7),
    )
    previous = at(23, 55)  # 22:55 UTC
    # same day
    assert change_window_start(
        config(1), previous, at(23, 58), changes
    ) == previous - timedelta(hours=6)
    # midnight in UTC+1: the daily window
    assert change_window_start(
        config(1), previous, at(0, 5, day=26), changes
    ) == previous - timedelta(days=7)
    # in UTC the day changes one hour later
    assert change_window_start(
        config(1, utc_offset_minutes=0), previous, at(0, 5, day=26), changes
    ) == previous - timedelta(hours=6)


def test_change_detection_rejects_invalid_windows():
    with pytest.raises(ValueError):
        ChangeDetection(lookback=timedelta(0))
    with pytest.raises(ValueError):
        ChangeDetection(
            lookback=timedelta(days=1), daily_lookback=timedelta(hours=6)
        )


def test_a_failing_datastream_keeps_the_watermark():
    source = sampled_source()
    source.info[21] = DatastreamInfo(21, None, 0)  # no samplingFrequency
    store = FakeStore([config(20), config(21)], now=at(12, 5))
    report = run_cycle(store, source)
    assert not report.ok and not report.watermark_saved
    assert "samplingFrequency" in report.datastreams[1].error
    assert store.count(20, "PT1H") == 2  # the healthy one is committed
    assert store.committed_watermark is None
    assert store.configs[20].initialized  # committed with its results
    assert not store.configs[21].initialized


def test_a_failing_datastream_does_not_repeat_the_first_run_of_the_others():
    # Fresh install, 21 always fails: the global watermark is never saved,
    # but 20 continues from its own watermark instead of starting again.
    source = sampled_source()
    source.info[21] = DatastreamInfo(21, None, 0)
    store = FakeStore([config(20), config(21)], now=at(12, 5))
    run_cycle(store, source)
    assert store.configs[20].watermark == at(12, 5)
    assert store.configs[21].watermark is None
    store.now = at(12, 15)
    report = run_cycle(store, source)
    assert not report.datastreams[0].initial
    assert not report.watermark_saved and store.committed_watermark is None
    assert store.configs[20].watermark == at(12, 15)


def test_a_failing_datastream_does_not_widen_the_window_of_the_others():
    # Without versioning, a stuck global watermark from the day before would
    # give every Datastream the daily window at every cycle.
    source = sampled_source()  # 10:10 to 12:00 on the 25th
    source.info[21] = DatastreamInfo(21, TEN, 0)
    store = FakeStore([config(20), config(21)], now=at(23, 55))
    run_cycle(store, source, changes=NO_VERSIONING)
    assert store.committed_watermark == at(23, 55)
    source.info[21] = DatastreamInfo(21, None, 0)  # 21 breaks
    store.now = at(0, 5, day=26)
    report = run_cycle(store, source, changes=NO_VERSIONING)
    # first cycle of the day: the daily window reads the 25th again
    assert report.datastreams[0].planned["PT1H"] > 0
    store.now = at(0, 15, day=26)
    report = run_cycle(store, source, changes=NO_VERSIONING)
    assert not report.watermark_saved
    assert store.committed_watermark == at(23, 55)
    # 20 continues from its own watermark (00:05 on the 26th): short window
    assert report.datastreams[0].planned["PT1H"] == 0


def test_a_fixed_datastream_catches_up_from_its_last_success():
    source = sampled_source()
    source.info[21] = DatastreamInfo(21, TEN, 0)
    for k in range(1, 13):
        t = at(10) + TEN * k
        source.add(21, Observation(t, 2.0), t + timedelta(seconds=30))
    store = FakeStore([config(20), config(21)], now=at(12, 5))
    run_cycle(store, source)
    assert store.configs[21].watermark == at(12, 5)

    source.info[21] = DatastreamInfo(21, None, 0)  # 21 breaks
    # a correction to 21 while it is broken (written at 12:20)
    source.add(21, Observation(at(11, 30), 50.0), at(12, 20))
    store.now = at(12, 25)
    run_cycle(store, source)
    assert store.configs[21].watermark == at(12, 5)  # unchanged while failing
    assert store.configs[20].watermark == at(12, 25)

    source.info[21] = DatastreamInfo(21, TEN, 0)  # 21 fixed
    store.now = at(12, 35)
    report = run_cycle(store, source)
    assert report.watermark_saved and store.configs[21].watermark == at(12, 35)
    # the observation written while it was broken is picked up
    assert not report.datastreams[1].initial
    assert store.rows[(21, "PT1H", at(11))].sum_value == 6 * 2.0 + 50.0


def test_a_failure_does_not_repeat_the_first_run_of_the_others():
    source = sampled_source()
    source.info[21] = DatastreamInfo(21, TEN, 0)
    for k in range(1, 13):
        t = at(10) + TEN * k
        source.add(21, Observation(t, 2.0), t + timedelta(seconds=30))
    source.info[22] = DatastreamInfo(
        22, None, 0
    )  # no samplingFrequency: fails
    store = FakeStore([config(20)], now=at(12, 5))
    assert run_cycle(store, source).watermark_saved

    # two new configurations; 22 fails
    store.configs[21] = config(21)
    store.configs[22] = config(22)
    store.now = at(12, 15)
    report = run_cycle(store, source)
    assert not report.watermark_saved and store.committed_watermark == at(
        12, 5
    )
    assert store.configs[21].initialized and not store.configs[22].initialized

    # 22 fixed: only 22 repeats the first run, 21 continues from the old watermark
    source.info[22] = DatastreamInfo(22, TEN, 0)
    store.now = at(12, 25)
    report = run_cycle(store, source)
    initial = {ds.datastream_id: ds.initial for ds in report.datastreams}
    assert initial == {20: False, 21: False, 22: True}
    assert report.watermark_saved and store.committed_watermark == at(12, 25)
    assert store.count(21, "PT1H") == 2


def test_test_only_does_not_set_initialized():
    store = FakeStore([config(20)], now=at(12, 5))
    run_cycle(store, sampled_source(), test_only=True)
    assert not store.configs[20].initialized


def test_restricted_cycle_needs_test_only():
    store = FakeStore([config(20)], now=at(12, 5))
    with pytest.raises(ValueError):
        run_cycle(store, sampled_source(), datastream_ids=[20])
    report = run_cycle(
        store, sampled_source(), test_only=True, datastream_ids=[99]
    )
    assert report.datastreams == []


def test_event_series_fills_zeros_up_to_the_reference():
    source = FakeSource()
    source.info[17] = DatastreamInfo(17, timedelta(minutes=1), 1)
    source.info[15] = DatastreamInfo(15, None, 0)
    source.add(17, Observation(at(10, 15), 0.2), at(10, 16))
    source.add(17, Observation(at(10, 17), 0.2), at(10, 18))
    for k in range(0, 13):  # reference every 10 minutes from 10:00 to 12:00
        source.add(15, Observation(at(10) + TEN * k, 13.6), at(10) + TEN * k)
    store = FakeStore(
        [
            config(
                17, mode="event", reference_datastream_id=15, start_time=at(10)
            )
        ],
        now=at(12, 30),
    )
    report = run_cycle(store, source)
    assert report.ok
    assert store.count(17, "PT10M") == 12  # (10:00 .. 12:00], limit 12:00
    assert store.count(17, "PT1H") == 2
    assert store.count(17, "P1D") == 0  # the day starts before start_time
    hour = store.rows[(17, "PT1H", at(10))]
    assert hour.sum_value == pytest.approx(0.4) and hour.count_value == 2
    zero = store.rows[(17, "PT10M", at(11))]
    assert zero.count_value == 0 and zero.result_quality == 2


def test_start_time_on_midnight_writes_nothing_before_it():
    source = FakeSource()
    source.info[7] = DatastreamInfo(7, TEN, 0)
    for k in range(0, 13):  # 00:00 .. 02:00 on 1 November, including 00:00
        t = datetime(2026, 11, 1, tzinfo=CET) + TEN * k
        source.add(7, Observation(t, 1.0), t)
    store = FakeStore(
        [config(7, start_time=datetime(2026, 11, 1, tzinfo=CET))],
        now=datetime(2026, 11, 1, 3, tzinfo=CET),
    )
    run_cycle(store, source)
    # 00:00 belongs to (23:00, 00:00], outside the domain: two hours
    assert store.count(7, "PT1H") == 2
    assert store.count(7, "P1M") == 1  # November only, no October row
    month = store.rows[(7, "P1M", datetime(2026, 11, 1, tzinfo=CET))]
    assert month.count_total == 12


def test_intervals_follow_the_sampling_frequency():
    """1 and 5 minutes: every interval; 10 minutes: from 1 hour; 1 hour: from 1 day."""
    expected = {
        timedelta(minutes=1): INTERVALS,
        timedelta(minutes=5): INTERVALS,
        TEN: INTERVALS[1:],
        timedelta(minutes=20): INTERVALS[1:],
        timedelta(hours=1): INTERVALS[2:],
    }
    for step, intervals in expected.items():
        source = FakeSource()
        source.info[30] = DatastreamInfo(30, step, 0)
        source.add(30, Observation(at(10, 1), 1.0), at(10, 2))
        store = FakeStore([config(30)], now=at(12, 5))
        report = run_cycle(store, source, test_only=True)
        planned = {
            interval
            for interval, count in report.datastreams[0].planned.items()
            if count
        }
        assert planned == set(intervals), step


def test_compute_plan_reads_each_window_once():
    source = sampled_source(hours=48)
    settings = CalculationSettings(
        min_input_quality=0, ignore_quality=True, sampling_step=TEN
    )
    buckets = tuple(
        Bucket(at(10) + TEN * k, at(10) + TEN * (k + 1)) for k in range(288)
    )
    results = compute_plan(
        source, 20, Plan(at(12, day=27), {"PT10M": buckets}), settings, None
    )
    assert len(results["PT10M"]) == 288
    assert source.reads == 1  # 2 days fit in one 7-day read


def test_a_year_bucket_reads_its_year_once_for_every_interval():
    year = Bucket(
        datetime(2026, 1, 1, tzinfo=CET), datetime(2027, 1, 1, tzinfo=CET)
    )
    months = tuple(
        Bucket(
            datetime(2026, m, 1, tzinfo=CET),
            datetime(2026 + m // 12, m % 12 + 1, 1, tzinfo=CET),
        )
        for m in range(1, 13)
    )
    days = tuple(
        Bucket(
            year.start + timedelta(days=k), year.start + timedelta(days=k + 1)
        )
        for k in range(365)
    )
    windows = list(
        read_windows(
            {"P1D": days, "P1M": months, "P1Y": (year,)}, timedelta(days=7)
        )
    )
    assert len(windows) == 1 and len(windows[0]) == 365 + 12 + 1
    # without the year bucket each month is its own window
    windows = list(
        read_windows({"P1D": days, "P1M": months}, timedelta(days=7))
    )
    assert len(windows) == 12


def test_a_week_across_the_new_year_stays_in_one_window():
    week = Bucket(
        datetime(2025, 12, 29, tzinfo=CET), datetime(2026, 1, 5, tzinfo=CET)
    )
    year = Bucket(
        datetime(2026, 1, 1, tzinfo=CET), datetime(2027, 1, 1, tzinfo=CET)
    )
    windows = list(
        read_windows({"P7D": (week,), "P1Y": (year,)}, timedelta(days=7))
    )
    assert windows == [[("P7D", week), ("P1Y", year)]]


def test_first_run_reads_far_less_than_once_per_interval():
    source = sampled_source(hours=48)
    store = FakeStore([config(20, start_time=at(10))], now=at(12, 5, day=27))
    report = run_cycle(store, source)
    assert report.ok
    assert (
        source.reads <= 3
    )  # first observation lookup aside, one window per year/month


def test_event_writes_the_bucket_in_progress_as_provisional():
    source = FakeSource()
    source.info[17] = DatastreamInfo(17, None, 0)
    source.info[15] = DatastreamInfo(15, None, 0)
    source.add(17, Observation(at(10, 15), 0.2), at(10, 16))
    for k in range(0, 8):  # reference from 10:00 to 11:10
        source.add(15, Observation(at(10) + TEN * k, 13.6), at(10) + TEN * k)
    store = FakeStore(
        [
            config(
                17, mode="event", reference_datastream_id=15, start_time=at(0)
            )
        ],
        now=at(11, 13),
    )
    assert run_cycle(store, source).ok
    day = store.rows[(17, "P1D", at(0))]
    assert day.evaluated_until == at(
        11, 10
    ) and day.sum_value == pytest.approx(0.2)
    hour = store.rows[(17, "PT1H", at(11))]
    assert hour.evaluated_until == at(11, 10) and hour.count_value == 0
    assert (
        17,
        "PT10M",
        at(11, 10),
    ) not in store.rows  # nothing after the reference
    # the reference moves on: the provisional buckets are recomputed
    source.add(17, Observation(at(11, 25), 0.2), at(11, 26))
    for k in range(8, 11):  # 11:20 .. 11:40
        source.add(15, Observation(at(10) + TEN * k, 13.6), at(10) + TEN * k)
    store.now = at(11, 43)
    assert run_cycle(store, source).ok
    hour = store.rows[(17, "PT1H", at(11))]
    assert hour.evaluated_until == at(
        11, 40
    ) and hour.sum_value == pytest.approx(0.2)
    day = store.rows[
        (17, "P1D", at(0))
    ]  # short interval: recomputed at every cycle
    assert day.evaluated_until == at(
        11, 40
    ) and day.sum_value == pytest.approx(0.4)


def test_writing_cycle_takes_and_releases_the_lock():
    store = FakeStore([], at(12, 5))
    report = run_cycle(store, FakeSource())
    assert report.ok and not report.skipped
    assert store.lock_calls == ["lock", "unlock"]


def test_cycle_is_skipped_when_another_one_holds_the_lock():
    store = FakeStore([], at(12, 5), watermark=at(11, 55))
    store.locked_elsewhere = True
    report = run_cycle(store, FakeSource())
    assert report.skipped and not report.ok
    assert store.committed_watermark == at(11, 55)
    assert store.lock_calls == ["lock"]


def test_test_only_needs_no_lock():
    store = FakeStore([], at(12, 5))
    store.locked_elsewhere = True
    report = run_cycle(store, FakeSource(), test_only=True)
    assert not report.skipped
    assert store.lock_calls == []


def test_two_years_first_run_plan_is_grouped_quickly():
    # a quadratic grouping took minutes here; one pass takes well under a second
    from service.planning import PlanConfig, plan_initial

    start = datetime(2024, 11, 25, tzinfo=CET)
    plan = plan_initial(
        PlanConfig(start_time=start),
        watermark=at(15, day=30),
        domain_start=start,
    )
    began = time.monotonic()
    windows = list(read_windows(plan.buckets, timedelta(days=7)))
    assert time.monotonic() - began < 10
    assert len(windows) == 3  # one per year
    assert sum(len(window) for window in windows) == sum(
        len(found) for found in plan.buckets.values()
    )
