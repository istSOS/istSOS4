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

"""Recompute command.

Recalculates the buckets of a period for some Datastreams, for example the
past months and years after a historical QC, which the cycle does not
recalculate on its own.

    python -m service.recompute --datastreams Ta_CAR,WT_BOL_PTC --interval P1M P1Y
    python -m service.recompute --datastream-id 10 18 --from 2025-01-01 --to 2025-12-31
    python -m service.recompute --all --test-only --show 3

Datastreams: --datastream-id (ids), --datastreams (names, separated by spaces
or commas) or both; --all for every enabled configuration.

Period: every bucket that overlaps [--from, --to) is recalculated as a whole,
with an upsert. A date is a whole day in the UTC offset of the configuration
(--to included); a date and time without offset is in that offset too.
Without --from the period starts at the domain start, without --to it ends at
the saved watermark; buckets are never evaluated past the saved watermark,
as in the cycle, so the open bucket stays provisional.

Intervals: --interval, by default those the cycle calculates for the
Datastream (a sampled series skips the intervals not longer than its
samplingFrequency; asking for one of them is an error for that Datastream).

The watermark and the initialized flags are not changed. A Datastream not yet
initialized is skipped: the next cycle calculates it from the start. Each
Datastream takes the cycle lock, waiting while a cycle is running, and is
committed on its own: cycles of the service can run between two of them.
--test-only calculates without writing and takes no lock.

Environment: as service.run (AGGREGATION_API_URL, AGGREGATION_API_USERNAME,
AGGREGATION_API_PASSWORD, AGGREGATION_DB_DSN, AGGREGATION_PAGE_SIZE).
Exit code 0 when every Datastream was recalculated or skipped, 1 otherwise
(also for a name not found or a Datastream without configuration).
"""

import argparse
import logging
import sys
import time
from dataclasses import dataclass, replace
from datetime import date, datetime
from datetime import time as day_time
from datetime import timedelta

from service import settings
from service.buckets import INTERVALS, fixed_timezone
from service.configure import (
    add_selection_arguments,
    check_selection,
    selected_datastreams,
)
from service.cycle import (
    DatastreamReport,
    calculation_settings,
    compute_plan,
    domain_start_of,
    plan_config,
    record_results,
)
from service.planning import Plan, plan_initial
from service.run import print_datastream
from service.source import Source
from service.store import Configuration, Store

logger = logging.getLogger("aggregation")

LOCK_POLL_SECONDS = 10.0  # wait between two attempts to take the cycle lock


@dataclass(frozen=True)
class Period:
    """What to recalculate: bounds (date or datetime, None = open) and intervals."""

    start: date | datetime | None = None
    end: date | datetime | None = None
    intervals: tuple = ()  # empty: those calculated for the Datastream


def parse_bound(text: str) -> date | datetime:
    """--from/--to value: a date (YYYY-MM-DD) or an ISO 8601 date and time."""
    try:
        if len(text.strip()) == 10:
            return date.fromisoformat(text.strip())
        return datetime.fromisoformat(text.strip())
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a date (YYYY-MM-DD) or an ISO 8601 date and time"
        )


def bound_instant(
    value: date | datetime | None, utc_offset_minutes: int, end: bool = False
) -> datetime | None:
    """Instant of a bound in the offset of a configuration.

    A date is midnight of that day, or of the next one for the end (the day
    is included); a date and time without offset is taken in that offset.
    """
    if value is None:
        return None
    zone = fixed_timezone(utc_offset_minutes)
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=zone)
    midnight = datetime.combine(value, day_time(), zone)
    return midnight + timedelta(days=1) if end else midnight


def in_period(bucket, start: datetime | None, end: datetime | None) -> bool:
    """True if the bucket overlaps [start, end)."""
    return (start is None or bucket.end > start) and (
        end is None or bucket.start < end
    )


def recompute_datastream(
    store: Store,
    source: Source,
    config: Configuration,
    watermark: datetime,
    period: Period,
    test_only: bool,
) -> DatastreamReport:
    """Recalculate the buckets of the period for one Datastream, up to the watermark.

    The buckets are those of a first run up to the watermark, restricted to
    the period and to the intervals asked for.
    """
    started = time.monotonic()
    datastream_id = config.datastream_id
    report = DatastreamReport(datastream_id)
    info = source.datastream_info(datastream_id)
    if config.mode == "sampled" and info.sampling_step is None:
        raise ValueError(
            f"Datastream {datastream_id} has no samplingFrequency in properties"
        )
    calculation = calculation_settings(
        config, info.sampling_step, info.constraint_count
    )
    planner = plan_config(config, info.sampling_step)
    asked = period.intervals or planner.intervals
    skipped = [
        interval for interval in asked if interval not in planner.intervals
    ]
    if skipped:
        raise ValueError(
            f"not aggregated for this Datastream: {', '.join(skipped)}"
        )
    planner = replace(
        planner,
        intervals=tuple(
            interval for interval in INTERVALS if interval in asked
        ),
    )

    reference_last = None
    if config.mode == "event":
        reference_last = source.last_observation_time(
            config.reference_datastream_id, until=watermark
        )
    domain_start = domain_start_of(source, config)
    plan = plan_initial(
        planner,
        watermark=watermark,
        domain_start=domain_start,
        reference_last=reference_last,
        first_bucket=config.start_time is None,
    )
    start = bound_instant(period.start, config.utc_offset_minutes)
    end = bound_instant(period.end, config.utc_offset_minutes, end=True)
    plan = Plan(
        plan.until,
        {
            interval: tuple(
                bucket for bucket in found if in_period(bucket, start, end)
            )
            for interval, found in plan.buckets.items()
        },
    )
    report.until = plan.until
    computed = compute_plan(
        source, datastream_id, plan, calculation, domain_start
    )
    record_results(store, report, plan, computed, test_only)
    if not test_only and config.mode == "sampled" and plan.until is not None:
        lower = max(
            (bound for bound in (start, config.start_time) if bound is not None),
            default=None,
        )
        upper = min(end, plan.until) if end is not None else plan.until
        if lower is None or lower < upper:
            for interval in planner.intervals:
                report.deleted[interval] = store.delete_stale_results(
                    datastream_id,
                    interval,
                    lower,
                    upper,
                    [result.bucket_start for result in computed[interval]],
                )
    report.seconds = time.monotonic() - started
    return report


def wait_for_lock(
    store: Store, poll_seconds: float = LOCK_POLL_SECONDS, sleep=time.sleep
) -> None:
    """Take the cycle lock, waiting while another process holds it."""
    waiting = False
    while not store.try_lock():
        if not waiting:
            logger.info("an aggregation cycle is running: waiting for it")
            waiting = True
        sleep(poll_seconds)


def run_recompute(
    store: Store,
    source: Source,
    datastream_ids: list[int],
    period: Period,
    test_only: bool = False,
    poll_seconds: float = LOCK_POLL_SECONDS,
    sleep=time.sleep,
) -> list[DatastreamReport]:
    """Recalculate each Datastream in its own lock and transaction; one failing does not stop the others."""
    reports = []
    for datastream_id in datastream_ids:
        if not test_only:
            wait_for_lock(store, poll_seconds, sleep)
        try:
            config = store.configuration(datastream_id)
            watermark = store.watermark()
            if config is None:
                raise ValueError("no configuration")
            if watermark is None or not config.initialized:
                report = DatastreamReport(
                    datastream_id,
                    skipped="not initialized: the next cycle calculates it",
                )
            else:
                report = recompute_datastream(
                    store, source, config, watermark, period, test_only
                )
            if test_only:
                store.rollback()
            else:
                store.commit()
        except (
            Exception
        ) as error:  # one Datastream failing must not stop the others
            store.rollback()
            report = DatastreamReport(
                datastream_id, error=f"{type(error).__name__}: {error}"
            )
        finally:
            if not test_only:
                store.unlock()
        log_report(report)
        reports.append(report)
    return reports


def log_report(report: DatastreamReport) -> None:
    """One log line per Datastream, like the cycle."""
    if report.error:
        logger.error(
            "datastream %d failed: %s", report.datastream_id, report.error
        )
    elif report.skipped:
        logger.warning(
            "datastream %d skipped: %s", report.datastream_id, report.skipped
        )
    else:
        logger.info(
            "datastream %d: recomputed until %s, planned %s, rows %s, deleted %s, %.1f s",
            report.datastream_id,
            report.until.isoformat() if report.until else None,
            report.planned,
            report.written,
            report.deleted,
            report.seconds,
        )


def period_reversed(period: Period) -> bool:
    """True if both bounds are given and the end comes before the start (same offset assumed)."""
    if period.start is None or period.end is None:
        return False
    start = bound_instant(period.start, 0)
    end = bound_instant(period.end, 0, end=True)
    return end <= start


def build_parser() -> argparse.ArgumentParser:
    """Command-line options."""
    parser = argparse.ArgumentParser(
        prog="python -m service.recompute",
        description="Recalculate the buckets of a period for some Datastreams.",
    )
    add_selection_arguments(parser, with_all=True)
    parser.add_argument(
        "--from",
        dest="start",
        type=parse_bound,
        help="start of the period (date or ISO 8601 date and time)",
    )
    parser.add_argument(
        "--to",
        dest="end",
        type=parse_bound,
        help="end of the period (a date is included)",
    )
    parser.add_argument(
        "--interval",
        nargs="+",
        choices=INTERVALS,
        default=[],
        help="intervals to recalculate (default: those of each Datastream)",
    )
    parser.add_argument(
        "--test-only",
        action="store_true",
        help="calculate without writing anything",
    )
    parser.add_argument(
        "--show",
        type=int,
        default=2,
        help="test only: first and last results printed per interval",
    )
    return parser


def main(argv=None) -> int:
    """Entry point: select the Datastreams, recalculate them, print a report."""
    parser = build_parser()
    args = parser.parse_args(argv)
    check_selection(parser, args)
    period = Period(args.start, args.end, tuple(args.interval))
    if period_reversed(period):
        parser.error("--to is before --from")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    client = settings.make_client()
    store = Store.connect(settings.database_dsn())
    try:
        datastream_ids, problems = selected_datastreams(store, args)
        store.rollback()
        for problem in problems:
            logger.warning(problem)
        reports = run_recompute(
            store,
            Source(client, settings.page_size()),
            datastream_ids,
            period,
            test_only=args.test_only,
        )
    finally:
        store.close()
        client.close()
    for report in reports:
        print_datastream(report, args.show, kind="recompute")
    failed = [report for report in reports if report.error]
    print(
        f"\n{len(reports)} Datastreams: {len(failed)} failed, "
        f"{sum(1 for report in reports if report.skipped)} skipped"
        f"{' - TEST ONLY, nothing written' if args.test_only else ''}"
    )
    return 1 if failed or problems else 0


if __name__ == "__main__":
    sys.exit(main())
