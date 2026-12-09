from datetime import datetime, timedelta, timezone

import pytest
from service import quality as q
from service.buckets import Bucket, bucket_containing
from service.calculation import (
    CalculationSettings,
    Observation,
    Status,
    calculate_bucket,
    classify,
    parse_sampling_frequency,
)

CET = timezone(timedelta(hours=1))
TEN_MINUTES = timedelta(minutes=10)
GOOD = q.build_mask(q.DATA_RAW, (q.PASSED,))  # 1 check passed: level 3
BAD = q.build_mask(q.DATA_RAW, (q.FAILED,))  # 1 check failed: level 1


def at(hour, minute=0, day=25):
    return datetime(2026, 11, day, hour, minute, tzinfo=CET)


def sampled(**overrides):
    values = dict(
        min_input_quality=3, sampling_step=TEN_MINUTES, constraint_count=1
    )
    values.update(overrides)
    return CalculationSettings(**values)


def event(**overrides):
    values = dict(min_input_quality=3, mode="event", constraint_count=1)
    values.update(overrides)
    return CalculationSettings(**values)


HOUR = Bucket(at(10), at(11))


def design_example():
    """Hourly bucket: 6 observations, one -999.9, one rejected."""
    return [
        Observation(at(10, 10), 1.0, GOOD),
        Observation(at(10, 20), -999.9, GOOD),
        Observation(at(10, 30), 9.0, BAD),
        Observation(at(10, 40), 2.0, GOOD),
        Observation(at(10, 50), 3.0, GOOD),
        Observation(at(11, 0), 4.0, GOOD),
    ]


# --- classification -----------------------------------------------------------


@pytest.mark.parametrize(
    "value", [None, "12.5", True, float("nan"), float("inf"), -999.9]
)
def test_missing_values(value):
    status = classify(Observation(at(10), value, GOOD), sampled())[0]
    assert status is Status.MISSING


def test_empty_missing_values_keeps_the_sentinel():
    status, value, quality = classify(
        Observation(at(10), -999.9, GOOD), sampled(missing_values=())
    )
    assert status is Status.ACCEPTED and value == -999.9


def test_rejected_and_accepted():
    assert (
        classify(Observation(at(10), 1, BAD), sampled())[0] is Status.REJECTED
    )
    assert (
        classify(Observation(at(10), 1, GOOD), sampled())[0] is Status.ACCEPTED
    )


def test_ignore_quality_accepts_unreadable_quality():
    settings = sampled(ignore_quality=True)
    assert (
        classify(Observation(at(10), 1, "abc"), settings)[0] is Status.ACCEPTED
    )


# --- sampled series -----------------------------------------------------------


def test_design_example_counters():
    result = calculate_bucket(HOUR, design_example(), sampled(), until=at(12))
    assert (
        result.count_total,
        result.count_numeric,
        result.count_accepted,
    ) == (6, 5, 4)
    assert result.expected_count == 6
    assert result.coverage == pytest.approx(4 / 6)
    assert result.max_gap == 2  # 10:20 and 10:30 without accepted observations
    assert result.evaluated_until == at(11)
    assert not result.provisional


def test_design_example_statistics_without_constraints():
    result = calculate_bucket(HOUR, design_example(), sampled(), until=at(12))
    assert result.count_value == 4
    assert result.sum_value == pytest.approx(10.0)
    assert (result.min_value, result.max_value) == (1.0, 4.0)
    assert result.avg_value == pytest.approx(2.5)
    assert (
        result.result_quality == GOOD
    )  # data 11, the check passed on all accepted


def test_design_example_fails_min_coverage():
    result = calculate_bucket(
        HOUR, design_example(), sampled(min_coverage=0.8), until=at(12)
    )
    assert result.count_accepted == 4
    assert result.count_value is None and result.sum_value is None
    assert result.avg_value is None
    assert result.result_quality & 0b11 == q.DATA_NO_DATA


def test_max_consecutive_missing():
    observations = design_example()
    assert calculate_bucket(
        HOUR, observations, sampled(max_consecutive_missing=2), at(12)
    ).sum_value
    assert (
        calculate_bucket(
            HOUR, observations, sampled(max_consecutive_missing=1), at(12)
        ).sum_value
        is None
    )


def test_sampled_bucket_without_observations_has_no_row():
    assert calculate_bucket(HOUR, [], sampled(), until=at(12)) is None


def test_only_missing_observations_give_a_null_row():
    observations = [Observation(at(10, 10), -999.9, GOOD)]
    result = calculate_bucket(HOUR, observations, sampled(), until=at(12))
    assert (
        result.count_total,
        result.count_numeric,
        result.count_accepted,
    ) == (1, 0, 0)
    assert result.count_value is None
    assert result.max_gap == 6


def test_station_switched_off_during_the_day():
    """60 observations until 10:00, then nothing."""
    day = Bucket(at(0), at(0, day=26))
    observations = [
        Observation(at(0) + TEN_MINUTES * k, float(k), GOOD)
        for k in range(1, 61)
    ]
    settings = sampled(min_coverage=0.8)

    provisional = calculate_bucket(day, observations, settings, until=at(10))
    assert provisional.provisional
    assert provisional.expected_count == 60
    assert provisional.coverage == 1.0
    assert provisional.count_value == 60

    closed = calculate_bucket(day, observations, settings, until=at(0, day=26))
    assert not closed.provisional
    assert closed.expected_count == 144
    assert closed.coverage == pytest.approx(60 / 144)
    assert closed.count_value is None


def test_right_closed_excludes_the_bucket_start():
    observations = [
        Observation(at(10), 99.0, GOOD),
        Observation(at(10, 10), 1.0, GOOD),
    ]
    result = calculate_bucket(HOUR, observations, sampled(), until=at(12))
    assert result.count_total == 1 and result.sum_value == 1.0


def test_left_closed_slots_and_membership():
    observations = [
        Observation(at(10), 1.0, GOOD),
        Observation(at(11), 99.0, GOOD),
    ]
    settings = sampled(boundary_mode="left_closed")
    result = calculate_bucket(HOUR, observations, settings, until=at(12))
    assert result.count_total == 1  # 11:00 belongs to the next bucket
    assert result.expected_count == 6  # slots 10:00 .. 10:50


def test_observations_after_until_are_ignored():
    observations = [
        Observation(at(10, 10), 1.0, GOOD),
        Observation(at(10, 50), 5.0, GOOD),
    ]
    result = calculate_bucket(HOUR, observations, sampled(), until=at(10, 30))
    assert result.count_total == 1
    assert result.expected_count == 3  # 10:10, 10:20, 10:30
    assert result.evaluated_until == at(10, 30)


def test_domain_start_limits_slots_and_observations():
    observations = [
        Observation(at(10, 10), 1.0, GOOD),
        Observation(at(10, 30), 5.0, GOOD),
        Observation(at(10, 40), 2.0, GOOD),
    ]
    result = calculate_bucket(
        HOUR, observations, sampled(), until=at(12), domain_start=at(10, 30)
    )
    # right_closed: the domain is (10:30, ...), so 10:30 itself is outside
    assert result.count_total == 1
    assert result.expected_count == 3  # 10:40, 10:50, 11:00


def test_domain_start_left_closed_includes_its_start():
    observations = [
        Observation(at(10, 30), 5.0, GOOD),
        Observation(at(10, 40), 2.0, GOOD),
    ]
    settings = sampled(boundary_mode="left_closed")
    result = calculate_bucket(
        HOUR, observations, settings, until=at(12), domain_start=at(10, 30)
    )
    assert result.count_total == 2
    assert result.expected_count == 3  # 10:30, 10:40, 10:50


def test_oversampling_gives_coverage_above_one():
    observations = [
        Observation(at(10, 10) + timedelta(minutes=5) * k, 1.0, GOOD)
        for k in range(11)
    ]
    result = calculate_bucket(HOUR, observations, sampled(), until=at(12))
    assert result.coverage > 1


def test_jitter_still_matches_the_slots():
    observations = [
        Observation(
            at(10, 10) + TEN_MINUTES * k + timedelta(seconds=20), 1.0, GOOD
        )
        for k in range(5)
    ] + [
        Observation(
            at(
                10,
                59,
            ),
            1.0,
            GOOD,
        )
    ]
    result = calculate_bucket(HOUR, observations, sampled(), until=at(12))
    assert result.max_gap == 0


def test_quality_mask_is_the_worst_check():
    settings = sampled(constraint_count=2, min_input_quality=2)
    both_ok = q.build_mask(q.DATA_RAW, (q.PASSED, q.PASSED))
    first_failed = q.build_mask(q.DATA_RAW, (q.FAILED, q.PASSED))
    observations = [
        Observation(at(10, 10), 1.0, both_ok),
        Observation(at(10, 20), 2.0, first_failed),
    ]
    result = calculate_bucket(HOUR, observations, settings, until=at(12))
    assert result.result_quality == q.build_mask(
        q.DATA_RAW, (q.FAILED, q.PASSED)
    )
    assert result.constraint_count == 2


def test_force_quality_replaces_the_mask():
    result = calculate_bucket(
        HOUR, design_example(), sampled(force_quality=15), until=at(12)
    )
    assert result.result_quality == 15


def test_force_quality_must_fit_the_checks():
    with pytest.raises(ValueError):
        sampled(force_quality=1 << 10)


def test_until_before_the_bucket_is_an_error():
    with pytest.raises(ValueError):
        calculate_bucket(HOUR, [], sampled(), until=at(10))


# --- event series -------------------------------------------------------------


def test_event_bucket_without_observations_is_zero():
    result = calculate_bucket(HOUR, [], event(), until=at(12))
    assert result.count_value == 0
    assert (
        result.sum_value,
        result.min_value,
        result.max_value,
        result.avg_value,
    ) == (0, 0, 0, 0)
    assert (
        result.expected_count is None
        and result.coverage is None
        and result.max_gap is None
    )
    assert (
        result.result_quality == 2
    )  # data pair 10 (filled), everything else 00


def test_event_zero_with_force_quality():
    result = calculate_bucket(HOUR, [], event(force_quality=3), until=at(12))
    assert result.result_quality == 3


def test_event_bucket_with_events():
    observations = [
        Observation(at(10, 5), 0.2, GOOD),
        Observation(at(10, 7), 0.2, GOOD),
    ]
    result = calculate_bucket(HOUR, observations, event(), until=at(12))
    assert result.count_value == 2
    assert result.sum_value == pytest.approx(0.4)
    assert result.result_quality == GOOD


def test_event_bucket_with_only_rejected_events_is_zero():
    observations = [Observation(at(10, 5), 0.2, BAD)]
    result = calculate_bucket(HOUR, observations, event(), until=at(12))
    assert result.count_total == 1 and result.count_accepted == 0
    assert result.count_value == 0 and result.sum_value == 0


def test_event_settings_reject_completeness_checks():
    with pytest.raises(ValueError):
        event(min_coverage=0.8)


# --- settings and sampling frequency -----------------------------------------


def test_sampled_needs_a_sampling_step():
    with pytest.raises(ValueError):
        CalculationSettings(min_input_quality=3)


@pytest.mark.parametrize(
    "text, step",
    [
        ("PT10M", timedelta(minutes=10)),
        ("PT1H", timedelta(hours=1)),
        ("P1D", timedelta(days=1)),
        ("PT30S", timedelta(seconds=30)),
        ("P1DT12H", timedelta(days=1, hours=12)),
    ],
)
def test_parse_sampling_frequency(text, step):
    assert parse_sampling_frequency(text) == step


@pytest.mark.parametrize(
    "text", ["P1M", "P1Y", "PT0S", "P", "PT", "10 minutes", None]
)
def test_parse_sampling_frequency_rejects(text):
    with pytest.raises(ValueError):
        parse_sampling_frequency(text)


# --- integration with bucket alignment -----------------------------------------


def test_bucket_from_alignment_and_calculation():
    bucket = bucket_containing(at(10, 35), "PT1H", 60)
    result = calculate_bucket(
        bucket, design_example(), sampled(), until=at(12)
    )
    assert result.bucket_start == at(10) and result.bucket_end == at(11)


def test_interval_observations_follow_boundary_mode():
    """Issue #260: right_closed assigns interval observations by end time."""
    first_hour = Bucket(at(10), at(11))
    second_hour = Bucket(at(11), at(12))
    observations = [
        Observation(
            at(10) + TEN_MINUTES * k,
            1.0,
            GOOD,
            at(10) + TEN_MINUTES * (k + 1),
        )
        for k in range(6)
    ] + [
        Observation(
            at(11) + TEN_MINUTES * k,
            10.0,
            GOOD,
            at(11) + TEN_MINUTES * (k + 1),
        )
        for k in range(6)
    ]

    r1 = calculate_bucket(first_hour, observations, sampled(), until=at(12))
    r2 = calculate_bucket(second_hour, observations, sampled(), until=at(12))
    assert (r1.count_value, r1.sum_value, r1.max_gap) == (6, 6.0, 0)
    assert (r2.count_value, r2.sum_value, r2.max_gap) == (6, 60.0, 0)

    left = sampled(boundary_mode="left_closed")
    l1 = calculate_bucket(first_hour, observations, left, until=at(12))
    l2 = calculate_bucket(second_hour, observations, left, until=at(12))
    assert (l1.count_value, l1.sum_value, l1.max_gap) == (6, 6.0, 0)
    assert (l2.count_value, l2.sum_value, l2.max_gap) == (6, 60.0, 0)


def test_instant_at_boundary_preserves_right_and_left_closed():
    first_hour = Bucket(at(10), at(11))
    second_hour = Bucket(at(11), at(12))
    instant = [Observation(at(11), 5.0, GOOD)]

    assert (
        calculate_bucket(first_hour, instant, sampled(), until=at(12)).sum_value
        == 5.0
    )
    assert calculate_bucket(second_hour, instant, sampled(), until=at(12)) is None

    left = sampled(boundary_mode="left_closed")
    assert calculate_bucket(first_hour, instant, left, until=at(12)) is None
    assert (
        calculate_bucket(second_hour, instant, left, until=at(12)).sum_value
        == 5.0
    )
