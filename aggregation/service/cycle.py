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

"""Aggregation cycle.

One cycle over every enabled configuration: plan the buckets, read the
observations, calculate and write the results. The results of each
Datastream are committed as soon as it is done, together with its
initialized flag after a first run; the new watermark only when no attempted
Datastream failed. Jobs awaiting navigation support are skipped. With test_only
nothing is written.

A Datastream initialized in a cycle whose watermark is not saved reads, at
the next cycle, the changes since the previous watermark: a part its first
run already covered, rewritten with the same values by the upsert.

Changes since the previous watermark (ChangeDetection):

with versioning
    the observations whose current version was written after the previous
    watermark (lower(systemTimeValidity)): new, late and corrected values of
    any age.
without versioning or for virtual observations
    the observations with phenomenonTime
    in a window before the previous watermark are read again and their
    buckets recalculated. The window is short (lookback) at every cycle and
    long (daily_lookback) at the first cycle of each day, in the fixed offset
    of the configuration. Historical changes outside the window need manual
    recomputation. Deletions can leave stale buckets for an operator to rebuild.
"""

import bisect
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from service.buckets import INTERVALS, fixed_timezone, intervals_for
from service.calculation import CalculationSettings, calculate_bucket
from service.planning import (
    Plan,
    PlanConfig,
    evaluation_limit,
    open_scheduled_buckets,
    plan_datastream,
    plan_initial,
    scheduled_candidates,
)
from service.source import DatastreamInfo, Source, SourceError
from service.store import Configuration, Store

logger = logging.getLogger("aggregation")

READ_SPAN = timedelta(
    days=7
)  # longest period read in one go (or one bucket, if longer)
WRITE_BATCH = 2000  # result rows per upsert


@dataclass(frozen=True)
class ChangeDetection:
    """How a cycle finds the observations changed since the previous watermark."""

    versioning: bool = True
    lookback: timedelta = timedelta(hours=6)  # every cycle, without versioning
    daily_lookback: timedelta = timedelta(days=7)  # first cycle of the day

    def __post_init__(self):
        """Reject windows that are not positive or a daily one shorter than the other."""
        if self.lookback <= timedelta(0):
            raise ValueError("lookback must be positive")
        if self.daily_lookback < self.lookback:
            raise ValueError(
                "daily_lookback must not be shorter than lookback"
            )


@dataclass
class DatastreamReport:
    """What a cycle did for one Datastream."""

    datastream_id: int
    initial: bool = False
    until: datetime | None = None
    planned: dict = field(default_factory=dict)  # interval -> buckets planned
    written: dict = field(
        default_factory=dict
    )  # interval -> rows written (computed in test_only)
    results: dict = field(
        default_factory=dict
    )  # interval -> results, test_only only
    error: str | None = None
    skipped: str | None = None  # why nothing was done (recompute)
    seconds: float = 0.0


@dataclass
class CycleReport:
    """What a cycle did overall."""

    watermark: datetime
    previous_watermark: datetime | None
    test_only: bool
    datastreams: list = field(default_factory=list)
    watermark_saved: bool = False
    skipped: bool = False  # another writing cycle was running

    @property
    def ok(self) -> bool:
        """True if the cycle ran and no Datastream failed."""
        return not self.skipped and all(
            report.error is None for report in self.datastreams
        )


def calculation_settings(
    config: Configuration, sampling_step, constraint_count
) -> CalculationSettings:
    """Calculation settings from a configuration and the Datastream metadata."""
    return CalculationSettings(
        min_input_quality=config.min_input_quality,
        mode=config.mode,
        ignore_quality=config.ignore_quality,
        force_quality=config.force_quality,
        min_coverage=config.min_coverage,
        max_consecutive_missing=config.max_consecutive_missing,
        missing_values=config.missing_values,
        boundary_mode=config.boundary_mode,
        sampling_step=sampling_step if config.mode == "sampled" else None,
        constraint_count=constraint_count,
    )


def plan_config(config: Configuration, sampling_step=None) -> PlanConfig:
    """Planner settings from a configuration and the Datastream samplingFrequency."""
    return PlanConfig(
        mode=config.mode,
        utc_offset_minutes=config.utc_offset_minutes,
        boundary_mode=config.boundary_mode,
        start_time=config.start_time,
        end_time=config.end_time,
        intervals=intervals_for(config.mode, sampling_step),
    )


def change_window_start(
    config: Configuration,
    previous_watermark: datetime,
    watermark: datetime,
    changes: ChangeDetection,
) -> datetime:
    """Start of the phenomenonTime window read again without versioning.

    daily_lookback when the cycle crosses midnight in the fixed offset of the
    configuration (also after a cycle that failed: the previous watermark is
    still the day before), lookback otherwise.
    """
    zone = fixed_timezone(config.utc_offset_minutes)
    new_day = (
        previous_watermark.astimezone(zone).date()
        != watermark.astimezone(zone).date()
    )
    lookback = changes.daily_lookback if new_day else changes.lookback
    return previous_watermark - lookback


def changed_observations(
    source: Source,
    config: Configuration,
    previous_watermark: datetime,
    watermark: datetime,
    changes: ChangeDetection,
    *,
    virtual: bool,
) -> list:
    """Observations changed since the previous watermark (see ChangeDetection)."""
    if changes.versioning and not virtual:
        return source.changed_observations(
            config.datastream_id, previous_watermark, watermark
        )
    return source.observations(
        config.datastream_id,
        change_window_start(config, previous_watermark, watermark, changes),
        watermark,
        virtual=virtual,
    )


def read_windows(buckets: dict, span: timedelta):
    """Buckets of every interval read together: lists of (interval, bucket).

    Buckets are taken by start. A window holds the buckets that start less
    than max(span, longest bucket of the window) after its first start: a year
    bucket takes every bucket that starts in its year, so on a first run each
    observation is read about once for all six intervals, not once per interval.
    """
    items = sorted(
        (
            (interval, bucket)
            for interval, found in buckets.items()
            for bucket in found
        ),
        key=lambda item: (item[1].start, item[1].start - item[1].end),
    )
    window = []
    first = longest = None
    for interval, bucket in items:
        if window and bucket.start >= first + max(span, longest):
            yield window
            window = []
        if not window:
            first, longest = bucket.start, bucket.end - bucket.start
        window.append((interval, bucket))
        longest = max(
            longest, bucket.end - bucket.start
        )  # kept as it goes: one pass
    if window:
        yield window


def compute_plan(
    source: Source,
    datastream_id: int,
    plan: Plan,
    settings: CalculationSettings,
    domain_start: datetime | None,
    read_span: timedelta = READ_SPAN,
    *,
    virtual: bool = False,
) -> dict:
    """{interval: results} of the planned buckets, reading each window of buckets once."""
    results = {interval: [] for interval in INTERVALS}
    for window in read_windows(plan.buckets, read_span):
        first = min(bucket.start for interval, bucket in window)
        last = min(max(bucket.end for interval, bucket in window), plan.until)
        observations = source.observations(datastream_id, first, last, virtual=virtual)
        observations.sort(key=lambda observation: observation.phenomenon_time)
        times = [observation.phenomenon_time for observation in observations]
        for interval, bucket in window:
            low = bisect.bisect_left(times, bucket.start)
            high = bisect.bisect_right(times, bucket.end)
            result = calculate_bucket(
                bucket,
                observations[low:high],
                settings,
                plan.until,
                domain_start,
            )
            if result is not None:
                results[interval].append(result)
    for found in results.values():
        found.sort(key=lambda result: result.bucket_start)
    return results


def domain_start_of(source: Source, config: Configuration) -> datetime | None:
    """start_time, or the first observation when start_time is not set.

    The domain follows the bucket closure: with right_closed it excludes its
    start, so a domain taken from the first observation starts just before it.
    """
    if config.start_time is not None:
        return config.start_time
    first = source.first_observation_time(config.datastream_id)
    if first is not None and config.boundary_mode == "right_closed":
        first -= timedelta(microseconds=1)
    return first


def capture_definitions(
    store: Store, config: Configuration, info: DatastreamInfo
) -> dict[int, dict]:
    """Capture definitions affecting this operation before any Observation reads."""
    definitions = {}
    if info.virtual_definition is not None:
        definitions[config.datastream_id] = info.virtual_definition
    if config.mode == "event":
        reference = store.virtual_definition(config.reference_datastream_id)
        if reference is not None:
            definitions[config.reference_datastream_id] = reference
    return definitions


def process_datastream(
    store: Store,
    source: Source,
    config: Configuration,
    watermark: datetime,
    previous_watermark: datetime | None,
    test_only: bool,
    changes: ChangeDetection = ChangeDetection(),
) -> DatastreamReport:
    """Plan, calculate and (unless test_only) write one Datastream."""
    started = time.monotonic()
    datastream_id = config.datastream_id
    report = DatastreamReport(datastream_id)
    info = source.datastream_info(datastream_id)
    definitions = capture_definitions(store, config, info)
    virtual = info.virtual_definition is not None
    if config.mode == "sampled" and info.sampling_step is None:
        raise ValueError(
            f"Datastream {datastream_id} has no samplingFrequency in properties"
        )
    settings = calculation_settings(
        config, info.sampling_step, info.constraint_count
    )
    planner = plan_config(config, info.sampling_step)

    reference_last = None
    if config.mode == "event":
        reference_last = source.last_observation_time(
            config.reference_datastream_id,
            until=watermark,
            virtual=config.reference_datastream_id in definitions,
        )

    domain_start = domain_start_of(source, config)
    report.initial = not config.initialized or previous_watermark is None

    if report.initial:
        plan: Plan = plan_initial(
            planner,
            watermark=watermark,
            domain_start=domain_start,
            reference_last=reference_last,
            first_bucket=config.start_time is None,
        )
    else:
        changed = changed_observations(
            source,
            config,
            previous_watermark,
            watermark,
            changes,
            virtual=virtual,
        )
        if config.mode == "sampled":
            keys = [
                (interval, bucket.start)
                for interval, pair in scheduled_candidates(
                    planner, watermark
                ).items()
                for bucket in pair
            ]
        else:
            until = evaluation_limit(planner, watermark, reference_last)
            keys = [
                (interval, bucket.start)
                for interval, bucket in open_scheduled_buckets(
                    planner, until
                ).items()
            ]
        plan = plan_datastream(
            planner,
            watermark=watermark,
            initialized=True,
            previous_watermark=previous_watermark,
            observation_times=[
                observation.phenomenon_time for observation in changed
            ],
            domain_start=domain_start,
            reference_last=reference_last,
            rows=store.row_info(datastream_id, keys),
            frontiers=(
                store.frontiers(datastream_id)
                if config.mode == "event"
                else None
            ),
        )

    report.until = plan.until
    computed = compute_plan(
        source, datastream_id, plan, settings, domain_start, virtual=virtual
    )
    record_results(store, report, plan, computed, test_only, definitions)
    report.seconds = time.monotonic() - started
    return report


def record_results(
    store: Store,
    report: DatastreamReport,
    plan: Plan,
    computed: dict,
    test_only: bool,
    definitions: dict[int, dict],
) -> None:
    """Count the planned buckets and write the results (keep them in test_only)."""
    if not test_only:
        for datastream_id, original in sorted(definitions.items()):
            if store.virtual_definition(datastream_id, lock=True) != original:
                raise SourceError(
                    f"Virtual definition of Datastream {datastream_id} changed during calculation"
                )
    for interval in INTERVALS:
        report.planned[interval] = len(plan.buckets.get(interval, ()))
        results = computed[interval]
        report.written[interval] = len(results)
        if test_only:
            report.results[interval] = results
            continue
        for index in range(0, len(results), WRITE_BATCH):
            store.upsert_results(
                report.datastream_id,
                interval,
                results[index : index + WRITE_BATCH],
            )


def run_cycle(
    store: Store,
    source: Source,
    test_only: bool = False,
    datastream_ids: list[int] | None = None,
    changes: ChangeDetection = ChangeDetection(),
) -> CycleReport:
    """One cycle over the enabled configurations.

    A writing cycle holds the cycle lock: if another process (the service or a
    manual run) is already running one, the cycle is skipped. test_only writes
    nothing and needs no lock. datastream_ids restricts the cycle to some
    Datastreams; allowed only with test_only, because the global watermark must
    cover every Datastream. changes says how changed observations are found.
    """
    if datastream_ids and not test_only:
        raise ValueError(
            "Restricting the cycle to some Datastreams needs test_only"
        )
    if test_only:
        return cycle_steps(store, source, test_only, datastream_ids, changes)
    if not store.try_lock():
        now = store.database_now()
        previous = store.watermark()
        store.rollback()
        logger.warning(
            "another aggregation cycle is running: this one is skipped"
        )
        return CycleReport(now, previous, test_only, skipped=True)
    try:
        return cycle_steps(store, source, test_only, datastream_ids, changes)
    finally:
        store.unlock()


def cycle_steps(
    store: Store,
    source: Source,
    test_only: bool,
    datastream_ids: list[int] | None,
    changes: ChangeDetection = ChangeDetection(),
) -> CycleReport:
    """The cycle itself: plan, calculate and write every Datastream (with its initialized flag), then the watermark."""
    watermark = store.database_now()
    previous = store.watermark()
    report = CycleReport(watermark, previous, test_only)
    configurations = store.enabled_configurations()
    store.rollback()  # end the read transaction: each Datastream gets its own
    if datastream_ids:
        configurations = [
            config
            for config in configurations
            if config.datastream_id in datastream_ids
        ]
    logger.info(
        "cycle watermark %s (previous %s), %d configurations%s",
        watermark.isoformat(),
        previous.isoformat() if previous else None,
        len(configurations),
        ", test_only" if test_only else "",
    )

    for config in configurations:
        try:
            datastream_report = process_datastream(
                store,
                source,
                config,
                watermark,
                previous,
                test_only,
                changes,
            )
            if test_only:
                store.rollback()
            else:
                if datastream_report.initial:
                    store.mark_initialized(
                        [config.datastream_id]
                    )  # same transaction as its results
                store.commit()
            logger.info(
                "datastream %d: %s run until %s, planned %s, rows %s, %.1f s",
                config.datastream_id,
                "first" if datastream_report.initial else "incremental",
                (
                    datastream_report.until.isoformat()
                    if datastream_report.until
                    else None
                ),
                datastream_report.planned,
                datastream_report.written,
                datastream_report.seconds,
            )
        except (
            Exception
        ) as error:  # one Datastream failing must not stop the others
            store.rollback()
            datastream_report = DatastreamReport(
                config.datastream_id, error=f"{type(error).__name__}: {error}"
            )
            logger.error(
                "datastream %d failed: %s",
                config.datastream_id,
                datastream_report.error,
            )
        report.datastreams.append(datastream_report)

    if test_only:
        store.rollback()
    elif report.ok:
        store.save_watermark(watermark)
        store.commit()
        report.watermark_saved = True
        logger.info("watermark saved: %s", watermark.isoformat())
    else:
        logger.warning(
            "some Datastreams failed: watermark not saved, next cycle repeats"
        )
    return report
