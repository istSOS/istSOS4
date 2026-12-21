# Copyright 2025 SUPSI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Bucket planning.

Decides which buckets one cycle recomputes for one Datastream. Pure
functions: the caller reads observations and existing rows, the planner only
decides. Rules:

sampled series
    first run: every bucket of the domain (buckets without observations give
    no row).
    later runs:
      10 minutes, 1 hour, 1 day, 7 days: buckets holding the observations
      changed since the previous watermark, plus every bucket that closed
      since then;
      1 month: the current month once a day, plus the previous month while it
      is not final;
      1 year: the current year once a month, plus the previous year while it
      is not final.
    "Once a day / month" is read from calculated_at of the current row, in the
    configured timezone.

intervals
    a sampled series skips the intervals not longer than its
    samplingFrequency (buckets.intervals_for): a 10-minute series starts at
    1 hour. Event series keep every interval.

event series
    nothing is evaluated after the last observation of the reference
    Datastream (the limit): buckets without events are 0 only up to there.
    The bucket holding the limit is written as provisional, evaluated up to
    the limit, like the buckets in progress of sampled series.
    Every interval: buckets holding the changed observations, plus the
    buckets from the end of the last final bucket (the frontier) to the
    limit, the provisional one included. On the first run the frontier is
    the start of the domain. The provisional month and year follow the
    sampled schedule: the month once a day, the year once a month.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from service.buckets import (
    INTERVALS,
    Bucket,
    as_utc,
    bucket_containing,
    iter_buckets,
    timezone_for,
)
from service.calculation import MODES

SHORT_INTERVALS = ("PT10M", "PT1H", "P1D", "P7D")
SCHEDULED_INTERVALS = ("P1M", "P1Y")


@dataclass(frozen=True)
class PlanConfig:
    """Configuration values used by the planner."""

    mode: str = "sampled"
    utc_offset_minutes: int = 60
    bucket_timezone: str | None = None
    boundary_mode: str = "right_closed"
    start_time: datetime | None = None
    end_time: datetime | None = None
    # Intervals aggregated for the Datastream (see buckets.intervals_for).
    intervals: tuple = INTERVALS

    def __post_init__(self):
        """Reject an unknown mode, offset or interval."""
        if self.mode not in MODES:
            raise ValueError(f"Unknown mode {self.mode!r}")
        timezone_for(self.utc_offset_minutes, self.bucket_timezone)
        unknown = set(self.intervals) - set(INTERVALS)
        if unknown:
            raise ValueError(f"Unknown intervals {sorted(unknown)}")


@dataclass(frozen=True)
class RowInfo:
    """What the planner needs of an existing result row."""

    bucket_end: datetime
    evaluated_until: datetime
    calculated_at: datetime

    @property
    def final(self) -> bool:
        """True if the row was calculated up to the end of its bucket."""
        return as_utc(self.evaluated_until) >= as_utc(self.bucket_end)


@dataclass(frozen=True)
class Plan:
    """Buckets to recompute per interval, and the instant to evaluate them up to.

    ``until`` is None when nothing can be evaluated (event series whose
    reference Datastream has no observation).
    """

    until: datetime | None
    buckets: dict[str, tuple[Bucket, ...]] = field(default_factory=dict)

    @property
    def empty(self) -> bool:
        """True if there is no bucket to recompute."""
        return not any(self.buckets.values())


def evaluation_limit(
    config: PlanConfig,
    watermark: datetime,
    reference_last: datetime | None = None,
):
    """Instant to evaluate up to: watermark, limited by end_time and (event) by the reference."""
    limit = watermark
    if config.end_time is not None:
        limit = min(limit, config.end_time)
    if config.mode == "event":
        if reference_last is None:
            return None
        limit = min(limit, reference_last)
    return limit


def scheduled_candidates(config: PlanConfig, watermark: datetime) -> dict:
    """Current and previous month and year: {interval: (current, previous)}.

    The caller looks up their rows and passes them to plan_datastream.
    """
    candidates = {}
    for interval in SCHEDULED_INTERVALS:
        current = bucket_containing(
            watermark,
            interval,
            config.utc_offset_minutes,
            config.boundary_mode,
            config.bucket_timezone,
        )
        previous = bucket_containing(
            as_utc(current.start) - timedelta(microseconds=1),
            interval,
            config.utc_offset_minutes,
            config.boundary_mode,
            config.bucket_timezone,
        )
        candidates[interval] = (current, previous)
    return candidates


def open_scheduled_buckets(config: PlanConfig, until: datetime | None) -> dict:
    """Month and year still in progress at until: {interval: bucket}; none if until is a bucket end.

    The caller looks up their rows (event series) and passes them to plan_datastream.
    """
    if until is None:
        return {}
    found = {}
    for interval in SCHEDULED_INTERVALS:
        bucket = bucket_containing(
            until,
            interval,
            config.utc_offset_minutes,
            config.boundary_mode,
            config.bucket_timezone,
        )
        if as_utc(bucket.end) > as_utc(until):
            found[interval] = bucket
    return found


def reaches_domain(bucket: Bucket, lower: datetime) -> bool:
    """True if the bucket holds instants of the domain, i.e. it ends after its start."""
    return as_utc(bucket.end) > as_utc(lower)


def instant_in_domain(
    instant: datetime, lower: datetime | None, boundary_mode: str
) -> bool:
    """True if the instant is in the domain: (lower, ...) right_closed, [lower, ...) left_closed."""
    if lower is None:
        return True
    instant, lower = as_utc(instant), as_utc(lower)
    return (
        instant > lower
        if boundary_mode == "right_closed"
        else instant >= lower
    )


def plan_initial(
    config: PlanConfig,
    *,
    watermark: datetime,
    domain_start: datetime | None,
    reference_last: datetime | None = None,
    first_bucket: bool = False,
) -> Plan:
    """First run: every bucket of the domain, of every interval.

    Event buckets are filled with zeros only where they start inside the
    domain; with ``first_bucket`` (domain taken from the first observation)
    the bucket holding that observation is included too. The bucket holding
    until is included as provisional, for both modes.
    """
    until = evaluation_limit(config, watermark, reference_last)
    if until is None:
        return Plan(None, {})
    lower = domain_start if domain_start is not None else config.start_time
    if lower is None or as_utc(lower) >= as_utc(until):
        return Plan(until, {interval: () for interval in config.intervals})
    buckets = {}
    for interval in config.intervals:
        found = []
        for bucket in iter_buckets(
            lower,
            until,
            interval,
            config.utc_offset_minutes,
            config.boundary_mode,
            config.bucket_timezone,
        ):
            if as_utc(bucket.start) >= as_utc(until) or not reaches_domain(
                bucket, lower
            ):
                continue
            if config.mode == "event":
                if as_utc(bucket.start) < as_utc(lower) and not (
                    first_bucket
                    and bucket.contains(lower, config.boundary_mode)
                ):
                    continue
            found.append(bucket)
        buckets[interval] = tuple(found)
    return Plan(until, buckets)


def scheduled_due(
    interval: str, row: RowInfo | None, watermark: datetime, config: PlanConfig
) -> bool:
    """True if the current month (year) was not calculated today (this month)."""
    if row is None:
        return True
    zone = timezone_for(config.utc_offset_minutes, config.bucket_timezone)
    computed = row.calculated_at.astimezone(zone)
    now = watermark.astimezone(zone)
    if interval == "P1M":
        return computed.date() < now.date()
    return (computed.year, computed.month) < (now.year, now.month)


def plan_datastream(
    config: PlanConfig,
    *,
    watermark: datetime,
    initialized: bool,
    observation_times: list[datetime],
    previous_watermark: datetime | None = None,
    domain_start: datetime | None = None,
    reference_last: datetime | None = None,
    rows: dict | None = None,
    frontiers: dict | None = None,
) -> Plan:
    """Buckets to recompute in a cycle.

    observation_times  phenomenonTime of the observations read in the cycle
                       (on later runs: those changed since the previous watermark).
    domain_start       start_time, or the first observation when start_time is not set.
    rows               {(interval, bucket_start): RowInfo} for the buckets of
                       scheduled_candidates (sampled) or open_scheduled_buckets
                       (event); missing key = no row.
    frontiers          event only: {interval: end of the latest final bucket}.
    """
    until = evaluation_limit(config, watermark, reference_last)
    if until is None:
        return Plan(None, {})
    if initialized and previous_watermark is None:
        raise ValueError(
            "An initialized Datastream needs the previous watermark"
        )
    lower = domain_start if domain_start is not None else config.start_time
    rows = rows or {}
    frontiers = frontiers or {}
    offset, closure = config.utc_offset_minutes, config.boundary_mode

    def usable(bucket: Bucket) -> bool:
        """Bucket inside the domain that starts before until (it may end after: provisional)."""
        return as_utc(bucket.start) < as_utc(until) and (
            lower is None or reaches_domain(bucket, lower)
        )

    times = [
        t
        for t in observation_times
        if as_utc(t) <= as_utc(until) and instant_in_domain(t, lower, closure)
    ]

    def touched(interval: str) -> set:
        """Buckets of the interval holding at least one of the observations."""
        return {
            bucket_containing(
                instant, interval, offset, closure, config.bucket_timezone
            )
            for instant in times
        }

    # Only the intervals aggregated for this Datastream are planned.
    selected: dict[str, set] = {
        interval: set() for interval in config.intervals
    }

    if config.mode == "event":
        open_buckets = open_scheduled_buckets(config, until)
        for interval in config.intervals:
            found = touched(interval)
            frontier = frontiers.get(interval) or lower
            if frontier is not None and as_utc(frontier) < as_utc(until):
                found |= {
                    bucket
                    for bucket in iter_buckets(
                        frontier,
                        until,
                        interval,
                        offset,
                        closure,
                        config.bucket_timezone,
                    )
                    if as_utc(bucket.start) >= as_utc(frontier)
                }
            current = open_buckets.get(interval)
            if current is not None:
                found.discard(current)
                if scheduled_due(
                    interval,
                    rows.get((interval, current.start)),
                    watermark,
                    config,
                ):
                    found.add(current)
            selected[interval] |= found
    elif not initialized:
        for interval in config.intervals:
            selected[interval] |= touched(interval)
    else:
        for interval in SHORT_INTERVALS:
            if interval not in selected:
                continue
            selected[interval] |= touched(interval)
            if as_utc(previous_watermark) < as_utc(until):
                selected[interval] |= {
                    bucket
                    for bucket in iter_buckets(
                        previous_watermark,
                        until,
                        interval,
                        offset,
                        closure,
                        config.bucket_timezone,
                    )
                    if as_utc(previous_watermark)
                    < as_utc(bucket.end)
                    <= as_utc(until)
                }
        candidates = scheduled_candidates(config, watermark)
        for interval in SCHEDULED_INTERVALS:
            if interval not in selected:
                continue
            current, previous = candidates[interval]
            if scheduled_due(
                interval,
                rows.get((interval, current.start)),
                watermark,
                config,
            ):
                selected[interval].add(current)
                previous_row = rows.get((interval, previous.start))
                if previous_row is None or not previous_row.final:
                    selected[interval].add(previous)

    buckets = {
        interval: tuple(
            sorted(
                (b for b in found if usable(b)),
                key=lambda b: as_utc(b.start),
            )
        )
        for interval, found in selected.items()
    }
    return Plan(until, buckets)
