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

"""Statistics of one bucket.

From the source observations of a bucket it computes counters, expected
observations, coverage, longest gap, count/sum/min/max/avg and the quality
mask, for sampled and event series. Pure functions: no database, no API.

The caller decides which buckets to compute and up to which instant
(``until``): the cycle watermark, possibly limited by end_time or, for event
series, by the last observation of the reference Datastream.
"""

import math
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum

from service import quality as q
from service.buckets import BOUNDARY_MODES, Bucket

MODES = ("sampled", "event")


class Status(Enum):
    """Outcome of the classification of one observation."""

    MISSING = "missing"  # not numeric, NULL, or one of missing_values
    REJECTED = (
        "rejected"  # numeric, but quality not good enough or not readable
    )
    ACCEPTED = "accepted"


@dataclass(frozen=True)
class Observation:
    """One source observation: time, value and resultQuality."""

    phenomenon_time: datetime
    result: object
    result_quality: object = None
    phenomenon_time_end: datetime | None = None

    def bucket_time(self, boundary_mode: str) -> datetime:
        """Instant used to assign this observation to a bucket."""
        if (
            boundary_mode == "right_closed"
            and self.phenomenon_time_end is not None
        ):
            return self.phenomenon_time_end
        return self.phenomenon_time


@dataclass(frozen=True)
class CalculationSettings:
    """Configuration values used to calculate the buckets of one Datastream."""

    min_input_quality: int
    mode: str = "sampled"
    ignore_quality: bool = False
    force_quality: int | None = None
    min_coverage: float | None = None
    max_consecutive_missing: int | None = None
    missing_values: tuple[float, ...] = (-999.9,)
    boundary_mode: str = "right_closed"
    sampling_step: timedelta | None = (
        None  # from samplingFrequency, sampled only
    )
    constraint_count: int = 0

    def __post_init__(self):
        """Reject inconsistent settings."""
        if self.mode not in MODES:
            raise ValueError(f"Unknown mode {self.mode!r}")
        if self.boundary_mode not in BOUNDARY_MODES:
            raise ValueError(f"Unknown boundary_mode {self.boundary_mode!r}")
        if not 0 <= self.min_input_quality <= 3:
            raise ValueError("min_input_quality must be between 0 and 3")
        if not 0 <= self.constraint_count <= q.MAX_CONSTRAINTS:
            raise ValueError("constraint_count out of range")
        if self.mode == "sampled":
            if self.sampling_step is None or self.sampling_step <= timedelta(
                0
            ):
                raise ValueError(
                    "A sampled Datastream needs a positive samplingFrequency"
                )
        elif (
            self.min_coverage is not None
            or self.max_consecutive_missing is not None
        ):
            raise ValueError(
                "min_coverage and max_consecutive_missing are sampled only"
            )
        if self.force_quality is not None and not q.mask_fits(
            self.force_quality, self.constraint_count
        ):
            raise ValueError(
                "force_quality does not fit the Datastream checks"
            )


@dataclass(frozen=True)
class BucketResult:
    """One result row, without datastream_id and calculated_at."""

    bucket_start: datetime
    bucket_end: datetime
    evaluated_until: datetime
    count_total: int
    count_numeric: int
    count_accepted: int
    count_value: int | None
    sum_value: float | None
    min_value: float | None
    max_value: float | None
    avg_value: float | None
    expected_count: int | None
    coverage: float | None
    max_gap: int | None
    result_quality: int
    constraint_count: int

    @property
    def provisional(self) -> bool:
        """True while the bucket is calculated only up to part of its length."""
        return self.evaluated_until < self.bucket_end


# ISO 8601 durations with days, hours, minutes and seconds only.
DURATION_PATTERN = re.compile(
    r"^P(?:(?P<days>\d+)D)?(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?"
    r"(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?$"
)


def parse_sampling_frequency(value: str) -> timedelta:
    """samplingFrequency (e.g. 'PT10M') to a timedelta; months and years are rejected."""
    match = (
        DURATION_PATTERN.match(value.strip())
        if isinstance(value, str)
        else None
    )
    if (
        not match
        or value.strip() in ("P", "PT")
        or value.strip().endswith("T")
    ):
        raise ValueError(
            f"samplingFrequency {value!r} is not a fixed ISO 8601 duration"
        )
    parts = {
        name: float(number)
        for name, number in match.groupdict().items()
        if number
    }
    step = timedelta(**parts)
    if step <= timedelta(0):
        raise ValueError("samplingFrequency must be positive")
    return step


def numeric_value(value) -> float | None:
    """The result as a finite float, or None (strings, booleans, NaN, infinity)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def classify(observation: Observation, settings: CalculationSettings):
    """Status, numeric value and decoded quality of one observation."""
    decoded = q.decode(observation.result_quality, settings.constraint_count)
    value = numeric_value(observation.result)
    if value is None or value in settings.missing_values:
        return Status.MISSING, None, decoded
    if q.is_accepted(
        decoded, settings.min_input_quality, settings.ignore_quality
    ):
        return Status.ACCEPTED, value, decoded
    return Status.REJECTED, value, decoded


def in_domain(
    instant: datetime, domain_start: datetime, boundary_mode: str
) -> bool:
    """True if the instant is in the domain: (start, ...) right_closed, [start, ...) left_closed."""
    if boundary_mode == "right_closed":
        return instant > domain_start
    return instant >= domain_start


def ceil_div(numerator: timedelta, step: timedelta) -> int:
    """Integer division of two durations, rounded up."""
    return -((-numerator) // step)


def slot_range(
    bucket: Bucket,
    until: datetime,
    settings: CalculationSettings,
    domain_start,
):
    """First and last index k of the expected slots bucket.start + k * step.

    Slots follow the bucket closure, stop at ``until`` and, when the domain
    starts inside the bucket, start after (right_closed) or at (left_closed)
    the domain start.
    """
    step = settings.sampling_step
    if settings.boundary_mode == "right_closed":
        first = 1
        last = (until - bucket.start) // step
    else:
        first = 0
        if until == bucket.end:
            last = ceil_div(bucket.end - bucket.start, step) - 1
        else:
            last = (until - bucket.start) // step
    if domain_start is not None and domain_start > bucket.start:
        offset = domain_start - bucket.start
        if settings.boundary_mode == "right_closed":
            first = max(first, offset // step + 1)
        else:
            first = max(first, ceil_div(offset, step))
    return first, last


def longest_gap(first: int, last: int, covered: set) -> int:
    """Longest run of consecutive slot indexes in [first, last] not in covered."""
    longest = current = 0
    for index in range(first, last + 1):
        if index in covered:
            current = 0
        else:
            current += 1
            longest = max(longest, current)
    return longest


def calculate_bucket(
    bucket: Bucket,
    observations: list[Observation],
    settings: CalculationSettings,
    until: datetime,
    domain_start: datetime | None = None,
) -> BucketResult | None:
    """Statistics of one bucket, or None for a sampled bucket without observations.

    Observations outside the bucket, after ``until`` or outside the domain are
    ignored. With right_closed the domain is (domain_start, ...): start_time
    00:00 makes (00:00, 00:10] the first 10-minute bucket.
    """
    if until <= bucket.start:
        raise ValueError("until must be after the bucket start")
    evaluated_until = min(until, bucket.end)

    def in_scope(observation):
        """True if the observation belongs to the bucket, the evaluated part and the domain."""
        instant = observation.bucket_time(settings.boundary_mode)
        return (
            bucket.contains(instant, settings.boundary_mode)
            and instant <= evaluated_until
            and (
                domain_start is None
                or in_domain(instant, domain_start, settings.boundary_mode)
            )
        )

    scoped = [
        observation for observation in observations if in_scope(observation)
    ]
    classified = [
        (observation, *classify(observation, settings))
        for observation in scoped
    ]
    numeric = [item for item in classified if item[1] is not Status.MISSING]
    accepted = [item for item in classified if item[1] is Status.ACCEPTED]
    values = [item[2] for item in accepted]

    if settings.mode == "sampled" and not scoped:
        return None

    # Completeness (sampled only) decides whether the statistics are calculated.
    expected = coverage = max_gap = None
    if settings.mode == "sampled":
        first, last = slot_range(
            bucket, evaluated_until, settings, domain_start
        )
        expected = max(0, last - first + 1)
        coverage = len(accepted) / expected if expected else None
        step = settings.sampling_step
        covered = {
            round(
                (
                    item[0].bucket_time(settings.boundary_mode)
                    - bucket.start
                )
                / step
            )
            for item in accepted
        }
        max_gap = longest_gap(first, last, covered) if expected else 0
        valid = bool(accepted)
        if settings.min_coverage is not None:
            valid = (
                valid
                and coverage is not None
                and coverage >= settings.min_coverage
            )
        if settings.max_consecutive_missing is not None:
            valid = valid and max_gap <= settings.max_consecutive_missing
        kind = "computed" if valid else "null"
    else:
        kind = "computed" if accepted else "zero"

    # Quality mask of the aggregate.
    checks = q.combine_checks(
        [item[3] for item in accepted], settings.constraint_count
    )
    if settings.force_quality is not None:
        mask = settings.force_quality
    elif kind == "computed":
        mask = q.build_mask(q.DATA_RAW, checks)
    elif kind == "zero":
        mask = q.build_mask(
            q.DATA_FILLED, (q.NOT_EXECUTED,) * settings.constraint_count
        )
    else:
        mask = q.build_mask(q.DATA_NO_DATA, checks)

    # count, sum, min, max, avg.
    if kind == "computed":
        total = math.fsum(values)
        statistics = (
            len(values),
            total,
            min(values),
            max(values),
            total / len(values),
        )
    elif kind == "zero":
        statistics = (0, 0.0, 0.0, 0.0, 0.0)
    else:
        statistics = (None, None, None, None, None)

    return BucketResult(
        bucket_start=bucket.start,
        bucket_end=bucket.end,
        evaluated_until=evaluated_until,
        count_total=len(scoped),
        count_numeric=len(numeric),
        count_accepted=len(accepted),
        count_value=statistics[0],
        sum_value=statistics[1],
        min_value=statistics[2],
        max_value=statistics[3],
        avg_value=statistics[4],
        expected_count=expected,
        coverage=coverage,
        max_gap=max_gap,
        result_quality=mask,
        constraint_count=settings.constraint_count,
    )
