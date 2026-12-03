"""Tests for the schedule and the service loop (fake clock, no database)."""

import logging
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest
from service.service import LONGEST_WAIT, Schedule, Service

UTC = timezone.utc


def at(hour, minute, second=0, microsecond=0):
    return datetime(
        2026, 11, 30, hour, minute, second, microsecond, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "now, expected",
    [
        (at(10, 0), at(10, 3)),
        (at(10, 2, 59, 999999), at(10, 3)),
        (
            at(10, 3),
            at(10, 13),
        ),  # strictly after: a cycle starting at 10:03 waits for 10:13
        (at(10, 3, 0, 1), at(10, 13)),
        (at(10, 12, 30), at(10, 13)),
        (at(10, 55), at(11, 3)),
        (at(23, 58), datetime(2026, 12, 1, 0, 3, tzinfo=UTC)),
    ],
)
def test_next_run_every_ten_minutes_at_minute_three(now, expected):
    assert Schedule().next_run(now) == expected


def test_next_run_keeps_the_timezone():
    cet = timezone(timedelta(hours=1))
    assert Schedule().next_run(
        datetime(2026, 11, 30, 10, 7, tzinfo=cet)
    ) == datetime(2026, 11, 30, 10, 13, tzinfo=cet)


def test_other_schedules():
    assert Schedule("0 * * * *").next_run(at(10, 0)) == at(11, 0)
    assert Schedule("5-59/15 * * * *").next_run(at(10, 21)) == at(10, 35)
    assert Schedule("3,13,23,33,43,53 * * * *").next_run(at(10, 4)) == at(
        10, 13
    )
    assert Schedule("* * * * *").next_run(at(10, 4, 30)) == at(10, 5)
    assert Schedule("@hourly").next_run(at(10, 4)) == at(11, 0)
    assert Schedule("30 2 * * *").next_run(at(10, 4)) == datetime(
        2026, 12, 1, 2, 30, tzinfo=UTC
    )


def test_spaces_around_the_expression_are_ignored():
    assert Schedule(" 3-59/10 * * * * ").next_run(at(10, 0)) == at(10, 3)


@pytest.mark.parametrize(
    "expression",
    ["", "bad", "3-59/10 * * *", "3-59/10 * * * * 0", "61 * * * *"],
)
def test_invalid_schedules(expression):
    with pytest.raises(ValueError):
        Schedule(expression)


class FakeClock:
    """Clock that moves only when the service sleeps or a cycle takes time."""

    def __init__(self, start):
        self.current = start
        self.sleeps = []

    def now(self):
        return self.current

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.current += timedelta(seconds=seconds)


def make_service(
    clock,
    cycles_before_stop,
    run_on_startup=False,
    cycle_seconds=0,
    fail=False,
):
    """Service whose cycle records the clock and stops the loop after some cycles."""
    started = []

    def cycle():
        started.append(clock.now())
        clock.current += timedelta(seconds=cycle_seconds)
        if len(started) >= cycles_before_stop:
            service.stop()
        if fail:
            raise RuntimeError("database down")

    service = Service(
        Schedule(),
        cycle,
        run_on_startup=run_on_startup,
        now=clock.now,
        sleep=clock.sleep,
    )
    return service, started


def test_cycles_run_at_the_scheduled_minutes():
    clock = FakeClock(at(10, 0, 20))
    service, started = make_service(clock, 3)
    service.run()
    assert started == [at(10, 3), at(10, 13), at(10, 23)]
    assert max(clock.sleeps) <= LONGEST_WAIT


def test_run_on_startup_runs_immediately_then_follows_the_schedule():
    clock = FakeClock(at(10, 7, 41))
    service, started = make_service(clock, 3, run_on_startup=True)
    service.run()
    assert started == [at(10, 7, 41), at(10, 13), at(10, 23)]


def test_without_run_on_startup_the_first_cycle_waits():
    clock = FakeClock(at(10, 7, 41))
    service, started = make_service(clock, 1)
    service.run()
    assert started == [at(10, 13)]


def test_a_long_cycle_skips_the_missed_times():
    clock = FakeClock(at(10, 0))
    service, started = make_service(clock, 2, cycle_seconds=25 * 60)
    service.run()
    assert started == [
        at(10, 3),
        at(10, 33),
    ]  # 10:13 and 10:23 missed while the first cycle ran


def test_a_failing_cycle_is_logged_and_the_service_continues(caplog):
    clock = FakeClock(at(10, 0))
    service, started = make_service(clock, 2, fail=True)
    with caplog.at_level(logging.ERROR, logger="aggregation"):
        service.run()
    assert started == [at(10, 3), at(10, 13)]
    assert "aggregation cycle failed" in caplog.text
    assert "database down" in caplog.text


def test_stop_while_waiting_ends_the_loop_without_a_cycle():
    clock = FakeClock(at(10, 0))
    started = []
    service = Service(
        Schedule(), lambda: started.append(clock.now()), now=clock.now
    )

    def sleep_and_stop(seconds):
        clock.sleep(seconds)
        service.stop()

    service.sleep = sleep_and_stop
    service.run()
    assert started == []


def test_stop_before_start_runs_nothing():
    clock = FakeClock(at(10, 0))
    started = []
    service = Service(
        Schedule(),
        lambda: started.append(clock.now()),
        now=clock.now,
        sleep=clock.sleep,
    )
    service.stop()
    service.run()
    assert started == []


def test_a_real_stop_wakes_the_sleeping_service():
    service = Service(Schedule("0 * * * *"), lambda: None)
    threading.Timer(0.2, service.stop).start()
    started = time.monotonic()
    service.run()
    assert time.monotonic() - started < 5
