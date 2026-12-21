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

"""Bucket alignment.

Finds which aggregation bucket an instant belongs to, for the six intervals
(10 minutes, 1 hour, 1 day, 7 days, 1 month, 1 year). Buckets are aligned on
the configured timezone: 7-day buckets start on Monday, months and years
follow the calendar. ``right_closed`` buckets are
``(start, end]``, ``left_closed`` buckets are ``[start, end)``.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

INTERVALS = ("PT10M", "PT1H", "P1D", "P7D", "P1M", "P1Y")

# Result table of each interval.
TABLES = {
    "PT10M": "observations_10min",
    "PT1H": "observations_1hour",
    "P1D": "observations_1day",
    "P7D": "observations_7days",
    "P1M": "observations_1month",
    "P1Y": "observations_1year",
}

BOUNDARY_MODES = ("right_closed", "left_closed")

# Nominal lengths used to skip sampled intervals; months and years are always
# aggregated.
FIXED_LENGTHS = {
    "PT10M": timedelta(minutes=10),
    "PT1H": timedelta(hours=1),
    "P1D": timedelta(days=1),
    "P7D": timedelta(days=7),
}


def intervals_for(mode: str, sampling_step: timedelta | None) -> tuple:
    """Intervals aggregated for a Datastream.

    A sampled series skips the intervals not longer than its samplingFrequency:
    each bucket would hold at most one value. A 10-minute series starts at 1
    hour, an hourly one at 1 day, a 1- or 5-minute one keeps every interval.
    Event series, and series without a samplingFrequency, keep every interval.
    """
    if mode != "sampled" or sampling_step is None:
        return INTERVALS
    return tuple(
        interval
        for interval in INTERVALS
        if interval not in FIXED_LENGTHS
        or FIXED_LENGTHS[interval] > sampling_step
    )


ONE_MICROSECOND = timedelta(microseconds=1)


@dataclass(frozen=True, eq=False)
class Bucket:
    """One aggregation bucket: start and end are timezone-aware instants."""

    start: datetime
    end: datetime

    def __eq__(self, other):
        if not isinstance(other, Bucket):
            return NotImplemented
        return as_utc(self.start) == as_utc(other.start) and as_utc(
            self.end
        ) == as_utc(other.end)

    def __hash__(self):
        return hash((as_utc(self.start), as_utc(self.end)))

    def contains(self, instant: datetime, boundary_mode: str) -> bool:
        """True if the instant falls in the bucket under the given closure."""
        instant = as_utc(instant)
        start, end = as_utc(self.start), as_utc(self.end)
        if boundary_mode == "right_closed":
            return start < instant <= end
        return start <= instant < end


def fixed_timezone(utc_offset_minutes: int) -> timezone:
    """Fixed-offset timezone, e.g. 60 -> UTC+01:00."""
    if not -840 <= utc_offset_minutes <= 840:
        raise ValueError("utc_offset_minutes must be between -840 and 840")
    return timezone(timedelta(minutes=utc_offset_minutes))


def timezone_for(
    utc_offset_minutes: int, bucket_timezone: str | None = None
) -> timezone | ZoneInfo:
    """Named IANA timezone when configured, otherwise the fixed offset."""
    if bucket_timezone is None:
        return fixed_timezone(utc_offset_minutes)
    try:
        return ZoneInfo(bucket_timezone)
    except (ValueError, ZoneInfoNotFoundError):
        raise ValueError(
            f"Unknown IANA timezone {bucket_timezone!r}"
        ) from None


def as_utc(instant: datetime) -> datetime:
    """Normalize an aware datetime for comparisons and elapsed-time math."""
    if instant.tzinfo is None:
        raise ValueError("instant must be timezone-aware")
    return instant.astimezone(timezone.utc)


def check_arguments(interval: str, boundary_mode: str) -> None:
    """Reject unknown intervals and closures."""
    if interval not in INTERVALS:
        raise ValueError(f"Unknown interval {interval!r}")
    if boundary_mode not in BOUNDARY_MODES:
        raise ValueError(f"Unknown boundary_mode {boundary_mode!r}")


def floor_to_interval(local: datetime, interval: str) -> datetime:
    """Start of the bucket holding a local time."""
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    if interval == "PT10M":
        return local.replace(
            minute=local.minute - local.minute % 10, second=0, microsecond=0
        )
    if interval == "PT1H":
        return local.replace(minute=0, second=0, microsecond=0)
    if interval == "P1D":
        return midnight
    if interval == "P7D":
        return midnight - timedelta(days=local.weekday())
    if interval == "P1M":
        return midnight.replace(day=1)
    return midnight.replace(month=1, day=1)


def next_start(start: datetime, interval: str) -> datetime:
    """Start of the following bucket."""
    if interval in ("PT10M", "PT1H"):
        return (as_utc(start) + FIXED_LENGTHS[interval]).astimezone(
            start.tzinfo
        )
    if interval in ("P1D", "P7D"):
        return start + FIXED_LENGTHS[interval]
    if interval == "P1M":
        if start.month == 12:
            return start.replace(year=start.year + 1, month=1)
        return start.replace(month=start.month + 1)
    return start.replace(year=start.year + 1)


def bucket_containing(
    instant: datetime,
    interval: str,
    utc_offset_minutes: int,
    boundary_mode: str = "right_closed",
    bucket_timezone: str | None = None,
) -> Bucket:
    """Bucket holding the instant.

    With right_closed an instant exactly on a boundary belongs to the bucket
    that ends there.
    """
    if instant.tzinfo is None:
        raise ValueError("instant must be timezone-aware")
    check_arguments(interval, boundary_mode)
    local = instant.astimezone(
        timezone_for(utc_offset_minutes, bucket_timezone)
    )
    if boundary_mode == "right_closed":
        local = (as_utc(local) - ONE_MICROSECOND).astimezone(local.tzinfo)
    start = floor_to_interval(local, interval)
    return Bucket(start, next_start(start, interval))


def iter_buckets(
    first: datetime,
    last: datetime,
    interval: str,
    utc_offset_minutes: int,
    boundary_mode: str = "right_closed",
    bucket_timezone: str | None = None,
):
    """Buckets, in order, holding at least one instant of [first, last]."""
    if as_utc(last) < as_utc(first):
        raise ValueError("last must not be before first")
    bucket = bucket_containing(
        first, interval, utc_offset_minutes, boundary_mode, bucket_timezone
    )
    while True:
        yield bucket
        if bucket.contains(last, boundary_mode) or as_utc(bucket.end) > as_utc(
            last
        ):
            return
        bucket = Bucket(bucket.end, next_start(bucket.end, interval))
