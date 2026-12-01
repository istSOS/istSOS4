from datetime import datetime, timedelta, timezone

import pytest
from service.buckets import INTERVALS, Bucket
from service.planning import (
    Plan,
    PlanConfig,
    RowInfo,
    evaluation_limit,
    plan_datastream,
    scheduled_candidates,
)

CET = timezone(timedelta(hours=1))
SAMPLED = PlanConfig()
EVENT = PlanConfig(mode="event")


def at(hour, minute=0, day=25, month=11, year=2026):
    return datetime(year, month, day, hour, minute, tzinfo=CET)


def starts(plan: Plan, interval: str):
    return [bucket.start for bucket in plan.buckets[interval]]


def final_row(bucket: Bucket, calculated_at):
    return RowInfo(bucket.end, bucket.end, calculated_at)


def provisional_row(bucket: Bucket, evaluated_until, calculated_at):
    return RowInfo(bucket.end, evaluated_until, calculated_at)


def today_rows(watermark, config=SAMPLED):
    """Month and year rows already computed today: no scheduled work."""
    rows = {}
    for interval, (current, previous) in scheduled_candidates(
        config, watermark
    ).items():
        rows[(interval, current.start)] = provisional_row(
            current, watermark, watermark
        )
        rows[(interval, previous.start)] = final_row(previous, previous.end)
    return rows


# --- limits -------------------------------------------------------------------


def test_limit_is_the_watermark():
    assert evaluation_limit(SAMPLED, at(12)) == at(12)


def test_limit_capped_by_end_time():
    assert evaluation_limit(PlanConfig(end_time=at(11)), at(12)) == at(11)


def test_event_limit_is_the_reference():
    assert evaluation_limit(EVENT, at(12), reference_last=at(11, 5)) == at(
        11, 5
    )
    assert evaluation_limit(EVENT, at(12), reference_last=None) is None


# --- sampled, first run -------------------------------------------------------


def test_first_run_takes_the_buckets_holding_observations():
    times = [at(10, 5), at(10, 15), at(14, 0, day=26)]
    plan = plan_datastream(
        SAMPLED,
        watermark=at(12, day=27),
        initialized=False,
        observation_times=times,
    )
    assert starts(plan, "PT10M") == [at(10), at(10, 10), at(13, 50, day=26)]
    assert starts(plan, "PT1H") == [at(10), at(13, day=26)]
    assert starts(plan, "P1D") == [at(0), at(0, day=26)]
    assert starts(plan, "P7D") == [at(0, day=23)]
    assert starts(plan, "P1M") == [at(0, day=1)]
    assert starts(plan, "P1Y") == [at(0, day=1, month=1)]
    assert plan.until == at(12, day=27)


def test_skipped_intervals_are_not_planned():
    """A 10-minute series (intervals from PT1H) gets no PT10M bucket."""
    config = PlanConfig(intervals=INTERVALS[1:])
    plan = plan_datastream(
        config,
        watermark=at(12, day=27),
        initialized=False,
        observation_times=[at(10, 5), at(10, 15)],
    )
    assert "PT10M" not in plan.buckets
    assert starts(plan, "PT1H") == [at(10)]
    watermark = at(10, 40)
    plan = plan_datastream(
        config,
        watermark=watermark,
        initialized=True,
        previous_watermark=at(10, 30),
        observation_times=[at(10, 35)],
        rows=today_rows(watermark, config),
    )
    assert "PT10M" not in plan.buckets
    assert starts(plan, "PT1H") == [at(10)]


def test_unknown_interval_is_rejected():
    with pytest.raises(ValueError):
        PlanConfig(intervals=("PT5M",))


# --- sampled, later runs ------------------------------------------------------


def test_new_observations_and_closed_buckets():
    watermark = at(10, 40)
    plan = plan_datastream(
        SAMPLED,
        watermark=watermark,
        initialized=True,
        previous_watermark=at(10, 30),
        observation_times=[at(10, 25), at(10, 35)],
        rows=today_rows(watermark),
    )
    # (10:20, 10:30] and (10:30, 10:40] are touched; (10:30, 10:40] also closed.
    assert starts(plan, "PT10M") == [at(10, 20), at(10, 30)]
    assert starts(plan, "PT1H") == [at(10)]
    assert starts(plan, "P1D") == [at(0)]
    assert plan.buckets["P1M"] == () and plan.buckets["P1Y"] == ()


def test_late_observation_of_yesterday():
    watermark = at(10, 40)
    plan = plan_datastream(
        SAMPLED,
        watermark=watermark,
        initialized=True,
        previous_watermark=at(10, 35),
        observation_times=[at(16, 5, day=24)],
        rows=today_rows(watermark),
    )
    assert at(16, day=24) in starts(plan, "PT10M")
    assert at(16, day=24) in starts(plan, "PT1H")
    assert starts(plan, "P1D") == [at(0, day=24)]
    assert starts(plan, "P7D") == [at(0, day=23)]
    assert plan.buckets["P1M"] == ()  # past months: manual recompute


def test_closed_buckets_without_new_observations():
    watermark = at(11, 5)
    plan = plan_datastream(
        SAMPLED,
        watermark=watermark,
        initialized=True,
        previous_watermark=at(10, 55),
        observation_times=[],
        rows=today_rows(watermark),
    )
    assert starts(plan, "PT10M") == [at(10, 50)]  # (10:50, 11:00] closed
    assert starts(plan, "PT1H") == [at(10)]  # (10:00, 11:00] closed
    assert plan.buckets["P1D"] == ()


def test_long_downtime_closes_many_buckets():
    watermark = at(11)
    plan = plan_datastream(
        SAMPLED,
        watermark=watermark,
        initialized=True,
        previous_watermark=at(8),
        observation_times=[],
        rows=today_rows(watermark),
    )
    assert len(plan.buckets["PT10M"]) == 18
    assert starts(plan, "PT1H") == [at(8), at(9), at(10)]


def test_initialized_needs_the_previous_watermark():
    with pytest.raises(ValueError):
        plan_datastream(
            SAMPLED, watermark=at(11), initialized=True, observation_times=[]
        )


# --- sampled, month and year --------------------------------------------------


def run_scheduled(watermark, rows):
    return plan_datastream(
        SAMPLED,
        watermark=watermark,
        initialized=True,
        previous_watermark=watermark - timedelta(minutes=10),
        observation_times=[],
        rows=rows,
    )


def test_month_and_year_without_rows_are_computed():
    plan = run_scheduled(at(10), {})
    assert starts(plan, "P1M") == [at(0, day=1, month=10), at(0, day=1)]
    assert starts(plan, "P1Y") == [
        at(0, day=1, month=1, year=2025),
        at(0, day=1, month=1),
    ]


def test_month_already_computed_today_is_skipped():
    watermark = at(10)
    plan = run_scheduled(watermark, today_rows(watermark))
    assert plan.buckets["P1M"] == ()


def test_month_computed_yesterday_is_due():
    watermark = at(0, 5)
    rows = today_rows(watermark)
    current = scheduled_candidates(SAMPLED, watermark)["P1M"][0]
    rows[("P1M", current.start)] = provisional_row(
        current, at(23, 55, day=24), at(23, 55, day=24)
    )
    plan = run_scheduled(watermark, rows)
    assert starts(plan, "P1M") == [
        at(0, day=1)
    ]  # previous month already final


def test_previous_month_is_finalised_after_the_change():
    watermark = at(0, 5, day=1, month=12)
    current, previous = scheduled_candidates(SAMPLED, watermark)["P1M"]
    assert previous.start == at(0, day=1, month=11)
    rows = {
        ("P1M", previous.start): provisional_row(
            previous, at(0, 5, day=30), at(0, 5, day=30)
        )
    }
    plan = run_scheduled(watermark, rows)
    assert starts(plan, "P1M") == [
        at(0, day=1, month=11),
        at(0, day=1, month=12),
    ]


def test_year_is_due_once_a_month():
    watermark = at(10, day=25)
    rows = today_rows(watermark)
    current = scheduled_candidates(SAMPLED, watermark)["P1Y"][0]
    rows[("P1Y", current.start)] = provisional_row(
        current, at(0, day=3), at(0, day=3)
    )
    assert run_scheduled(watermark, rows).buckets["P1Y"] == ()
    rows[("P1Y", current.start)] = provisional_row(
        current, at(0, day=3, month=10), at(0, day=3, month=10)
    )
    assert starts(run_scheduled(watermark, rows), "P1Y") == [
        at(0, day=1, month=1)
    ]


def test_scheduled_candidates_right_closed_at_midnight():
    # 1 December 00:00 still belongs to November with right_closed buckets.
    current, previous = scheduled_candidates(SAMPLED, at(0, day=1, month=12))[
        "P1M"
    ]
    assert current == Bucket(at(0, day=1, month=11), at(0, day=1, month=12))
    assert previous.start == at(0, day=1, month=10)


def test_scheduled_candidates_left_closed():
    config = PlanConfig(boundary_mode="left_closed")
    current, previous = scheduled_candidates(config, at(0, day=1, month=12))[
        "P1M"
    ]
    assert current.start == at(0, day=1, month=12)
    assert previous.start == at(0, day=1, month=11)


# --- domain limits ------------------------------------------------------------


def test_observations_before_the_domain_are_ignored():
    plan = plan_datastream(
        SAMPLED,
        watermark=at(12),
        initialized=False,
        observation_times=[at(9, 15), at(10, 15)],
        domain_start=at(10),
    )
    assert starts(plan, "PT10M") == [at(10, 10)]


def test_end_time_caps_the_plan():
    config = PlanConfig(end_time=at(10, 30))
    plan = plan_datastream(
        config,
        watermark=at(12),
        initialized=False,
        observation_times=[at(10, 15), at(10, 45)],
    )
    assert plan.until == at(10, 30)
    assert starts(plan, "PT10M") == [at(10, 10)]


# --- event series -------------------------------------------------------------


def test_event_without_reference_observations_evaluates_nothing():
    plan = plan_datastream(
        EVENT,
        watermark=at(12),
        initialized=False,
        observation_times=[at(10, 5)],
    )
    assert plan.until is None and plan.empty


def test_event_first_run_fills_from_the_domain_start():
    plan = plan_datastream(
        EVENT,
        watermark=at(12),
        initialized=False,
        observation_times=[],
        domain_start=at(10),
        reference_last=at(11, 5),
    )
    # Up to 11:05: (11:00, 11:10] and (11:00, 12:00] are provisional.
    assert starts(plan, "PT10M") == [
        at(10) + timedelta(minutes=10) * k for k in range(7)
    ]
    assert starts(plan, "PT1H") == [at(10), at(11)]
    assert plan.buckets["P1D"] == ()  # the day starts before the domain
    assert plan.until == at(11, 5)


def test_event_later_run_moves_the_frontier_and_takes_late_events():
    plan = plan_datastream(
        EVENT,
        watermark=at(12),
        initialized=True,
        previous_watermark=at(11, 50),
        observation_times=[at(10, 15)],
        domain_start=at(10),
        reference_last=at(11, 25),
        frontiers={"PT10M": at(11), "PT1H": at(11)},
    )
    # late event (10:10), then from the frontier to 11:25, (11:20, 11:30] provisional
    assert starts(plan, "PT10M") == [
        at(10, 10),
        at(11),
        at(11, 10),
        at(11, 20),
    ]
    assert starts(plan, "PT1H") == [
        at(10),
        at(11),
    ]  # late event; (11:00, 12:00] provisional


def test_event_provisional_bucket_is_recomputed_until_final():
    common = dict(
        watermark=at(12),
        initialized=True,
        previous_watermark=at(11, 50),
        observation_times=[],
        domain_start=at(10),
    )
    # (11:20, 11:30] was written as provisional: the frontier is still 11:20
    plan = plan_datastream(
        EVENT,
        reference_last=at(11, 28),
        frontiers={"PT10M": at(11, 20)},
        **common
    )
    assert starts(plan, "PT10M") == [at(11, 20)]
    plan = plan_datastream(
        EVENT,
        reference_last=at(11, 30),
        frontiers={"PT10M": at(11, 20)},
        **common
    )
    assert starts(plan, "PT10M") == [
        at(11, 20)
    ]  # now final: ends at the limit


def test_event_open_month_follows_the_daily_schedule():
    config = PlanConfig(mode="event", start_time=at(0, day=1))
    month = Bucket(at(0, day=1), at(0, day=1, month=12))
    common = dict(
        watermark=at(12),
        initialized=True,
        previous_watermark=at(11, 50),
        observation_times=[at(11, 5)],
        domain_start=at(0, day=1),
        reference_last=at(11, 30),
        frontiers={"P1M": at(0, day=1)},
    )
    today = {("P1M", month.start): RowInfo(month.end, at(11, 20), at(11, 23))}
    assert plan_datastream(config, rows=today, **common).buckets["P1M"] == ()
    yesterday = {
        ("P1M", month.start): RowInfo(
            month.end, at(11, 20, day=24), at(11, 23, day=24)
        )
    }
    assert starts(
        plan_datastream(config, rows=yesterday, **common), "P1M"
    ) == [month.start]
    assert starts(plan_datastream(config, rows={}, **common), "P1M") == [
        month.start
    ]


def test_open_scheduled_buckets():
    from service.planning import open_scheduled_buckets

    found = open_scheduled_buckets(EVENT, at(11, 30))
    assert found["P1M"].start == at(0, day=1)
    assert found["P1Y"].start == datetime(2026, 1, 1, tzinfo=CET)
    # until on a month end (right_closed): that month is closed, nothing open
    assert "P1M" not in open_scheduled_buckets(EVENT, at(0, day=1, month=12))
    assert open_scheduled_buckets(EVENT, None) == {}


def test_event_observations_after_the_limit_wait():
    plan = plan_datastream(
        EVENT,
        watermark=at(12),
        initialized=True,
        previous_watermark=at(11, 50),
        observation_times=[at(11, 45)],
        domain_start=at(10),
        reference_last=at(11, 30),
        frontiers={"PT10M": at(11, 30)},
    )
    assert plan.buckets["PT10M"] == ()


def test_event_first_run_from_the_first_observation_includes_its_bucket():
    from service.planning import plan_initial

    common = dict(
        watermark=at(12), domain_start=at(10, 15), reference_last=at(11)
    )
    strict = plan_initial(EVENT, **common)
    assert starts(strict, "PT10M")[0] == at(10, 20)
    with_first = plan_initial(EVENT, first_bucket=True, **common)
    assert starts(with_first, "PT10M")[0] == at(10, 10)


def test_sampled_first_run_keeps_the_bucket_ending_at_the_first_observation():
    from service.planning import plan_initial

    # the cycle passes the first observation minus 1 microsecond (right_closed)
    plan = plan_initial(
        SAMPLED,
        watermark=at(12),
        domain_start=at(10, 10) - timedelta(microseconds=1),
    )
    assert starts(plan, "PT10M")[0] == at(10)


def test_start_time_on_a_boundary_excludes_the_previous_bucket():
    from service.planning import plan_initial

    config = PlanConfig(start_time=at(0, day=1))
    plan = plan_initial(
        config, watermark=at(12, day=2), domain_start=at(0, day=1)
    )
    assert starts(plan, "PT10M")[0] == at(
        0, day=1
    )  # (00:00, 00:10], not (23:50, 00:00]
    assert starts(plan, "P1D") == [at(0, day=1), at(0, day=2)]
    assert starts(plan, "P1M") == [at(0, day=1)]  # October is not touched
