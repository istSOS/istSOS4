from datetime import datetime, timedelta, timezone

import pytest
from service.buckets import (
    INTERVALS,
    Bucket,
    as_utc,
    bucket_containing,
    intervals_for,
    iter_buckets,
)

UTC = timezone.utc
CET = timezone(timedelta(hours=1))


def utc(*args):
    return datetime(*args, tzinfo=UTC)


def local(*args):
    return datetime(*args, tzinfo=CET)


@pytest.mark.parametrize(
    "interval, start, end",
    [
        ("PT10M", local(2026, 11, 26, 0, 30), local(2026, 11, 26, 0, 40)),
        ("PT1H", local(2026, 11, 26, 0), local(2026, 11, 26, 1)),
        ("P1D", local(2026, 11, 26), local(2026, 11, 27)),
        ("P7D", local(2026, 11, 23), local(2026, 11, 30)),  # Monday to Monday
        ("P1M", local(2026, 11, 1), local(2026, 12, 1)),
        ("P1Y", local(2026, 1, 1), local(2027, 1, 1)),
    ],
)
def test_alignment_on_fixed_offset(interval, start, end):
    # 23:35 UTC on 25 Nov is 00:35 on Thursday 26 Nov at UTC+01:00.
    bucket = bucket_containing(utc(2026, 11, 25, 23, 35), interval, 60)
    assert bucket == Bucket(start, end)


def test_right_closed_boundary_belongs_to_previous_bucket():
    midnight = local(2026, 11, 26)
    bucket = bucket_containing(midnight, "P1D", 60, "right_closed")
    assert bucket == Bucket(local(2026, 11, 25), midnight)


def test_left_closed_boundary_belongs_to_next_bucket():
    midnight = local(2026, 11, 26)
    bucket = bucket_containing(midnight, "P1D", 60, "left_closed")
    assert bucket == Bucket(midnight, local(2026, 11, 27))


def test_offset_changes_the_day():
    instant = utc(2026, 11, 25, 23, 30)
    assert bucket_containing(instant, "P1D", 0).start == utc(2026, 11, 25)
    assert bucket_containing(instant, "P1D", 60).start == local(2026, 11, 26)


@pytest.mark.parametrize(
    "day_start, hours",
    [
        (utc(2027, 3, 27, 23), 23),
        (utc(2027, 10, 30, 22), 25),
    ],
)
def test_iana_timezone_days_follow_dst(day_start, hours):
    bucket = bucket_containing(
        day_start + timedelta(hours=12),
        "P1D",
        60,
        bucket_timezone="Europe/Zurich",
    )
    assert as_utc(bucket.start) == day_start
    assert as_utc(bucket.end) == day_start + timedelta(hours=hours)


def test_iana_timezone_keeps_repeated_fall_hour_buckets_distinct():
    first = bucket_containing(
        utc(2027, 10, 31, 0, 30),
        "PT1H",
        60,
        bucket_timezone="Europe/Zurich",
    )
    second = bucket_containing(
        utc(2027, 10, 31, 1, 30),
        "PT1H",
        60,
        bucket_timezone="Europe/Zurich",
    )
    assert first != second
    assert len({first, second}) == 2
    assert as_utc(second.start) - as_utc(first.start) == timedelta(hours=1)


def test_offset_not_multiple_of_an_hour_shifts_hours():
    bucket = bucket_containing(utc(2026, 11, 25, 10, 10), "PT1H", 330)
    assert bucket.start.utcoffset() == timedelta(minutes=330)
    assert bucket.start == utc(2026, 11, 25, 9, 30)


def test_month_and_year_wrap():
    december = bucket_containing(local(2026, 12, 15), "P1M", 60)
    assert december.end == local(2027, 1, 1)
    first_of_january = bucket_containing(
        local(2027, 1, 1), "P1M", 60, "right_closed"
    )
    assert first_of_january == december


def test_naive_datetime_is_rejected():
    with pytest.raises(ValueError):
        bucket_containing(datetime(2026, 11, 26), "P1D", 60)


def test_unknown_interval_is_rejected():
    with pytest.raises(ValueError):
        bucket_containing(utc(2026, 11, 26), "PT30M", 60)


def test_iter_buckets_right_closed():
    buckets = list(
        iter_buckets(
            local(2026, 11, 26, 10), local(2026, 11, 26, 11), "PT10M", 60
        )
    )
    # 10:00 belongs to (09:50, 10:00]; 11:00 closes (10:50, 11:00].
    assert buckets[0] == Bucket(
        local(2026, 11, 26, 9, 50), local(2026, 11, 26, 10)
    )
    assert buckets[-1] == Bucket(
        local(2026, 11, 26, 10, 50), local(2026, 11, 26, 11)
    )
    assert len(buckets) == 7


def test_iter_buckets_left_closed():
    buckets = list(
        iter_buckets(
            local(2026, 11, 26, 10),
            local(2026, 11, 26, 11),
            "PT10M",
            60,
            "left_closed",
        )
    )
    assert buckets[0].start == local(2026, 11, 26, 10)
    assert buckets[-1] == Bucket(
        local(2026, 11, 26, 11), local(2026, 11, 26, 11, 10)
    )
    assert len(buckets) == 7


def test_iter_buckets_are_contiguous():
    buckets = list(
        iter_buckets(local(2026, 1, 15), local(2026, 6, 15), "P1M", 60)
    )
    assert [b.start.month for b in buckets] == [1, 2, 3, 4, 5, 6]
    assert all(a.end == b.start for a, b in zip(buckets, buckets[1:]))


@pytest.mark.parametrize(
    "step, expected",
    [
        (timedelta(minutes=1), INTERVALS),
        (timedelta(minutes=5), INTERVALS),
        (timedelta(minutes=10), ("PT1H", "P1D", "P7D", "P1M", "P1Y")),
        (timedelta(minutes=20), ("PT1H", "P1D", "P7D", "P1M", "P1Y")),
        (timedelta(hours=1), ("P1D", "P7D", "P1M", "P1Y")),
        (timedelta(days=1), ("P7D", "P1M", "P1Y")),
        (timedelta(days=7), ("P1M", "P1Y")),
    ],
)
def test_sampled_intervals_skip_those_not_longer_than_the_step(step, expected):
    """A sampled series starts above its own sampling frequency."""
    assert intervals_for("sampled", step) == expected


def test_event_and_unknown_frequency_keep_every_interval():
    """Event series and series without samplingFrequency: all intervals."""
    assert intervals_for("event", timedelta(minutes=10)) == INTERVALS
    assert intervals_for("sampled", None) == INTERVALS
