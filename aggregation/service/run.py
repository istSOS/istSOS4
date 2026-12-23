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

"""Run command.

Runs one aggregation cycle and prints a report.

    python -m service.run --test-only [--datastream-id 17 ...] [--show 3]
    python -m service.run

Environment:
    AGGREGATION_API_URL        istSOS4 API root including the version
    AGGREGATION_API_USERNAME   optional, with AGGREGATION_API_PASSWORD when authorization is enabled
    AGGREGATION_API_PASSWORD
    AGGREGATION_DB_DSN         e.g. host=localhost port=45432 dbname=istsos user=postgres password=***
    AGGREGATION_PAGE_SIZE      observations per API request (default 1000)
    VERSIONING                 1 when istSOS4 has versioning (default 0)
    AGGREGATION_LOOKBACK       without versioning: window of every cycle (default PT6H)
    AGGREGATION_DAILY_LOOKBACK without versioning: window of the first cycle of the day (default P7D)

--test-only reads and calculates everything but writes nothing (no results,
no watermark). --datastream-id restricts the cycle and needs --test-only.
Exit code 0 when every Datastream succeeded, 1 otherwise (also when another
writing cycle is running and this one is skipped).
"""

import argparse
import logging
import sys

from service import settings
from service.cycle import CycleReport, DatastreamReport, run_cycle
from service.source import Source
from service.store import Store


def format_number(number) -> str:
    """Number for the report: NULL for None, compact for floats."""
    return (
        "NULL"
        if number is None
        else f"{number:g}" if isinstance(number, float) else str(number)
    )


def print_datastream(ds: DatastreamReport, show: int, kind: str = "") -> None:
    """Print what was done for one Datastream and, in test_only, a sample of its results."""
    if ds.error:
        print(f"\ndatastream {ds.datastream_id}: FAILED - {ds.error}")
        return
    if ds.skipped:
        print(f"\ndatastream {ds.datastream_id}: skipped - {ds.skipped}")
        return
    kind = kind or ("first run" if ds.initial else "incremental")
    until = ds.until.isoformat() if ds.until else "nothing to evaluate"
    print(
        f"\ndatastream {ds.datastream_id}: {kind}, until {until}, {ds.seconds:.1f} s"
    )
    for interval, planned in ds.planned.items():
        deleted = ds.deleted.get(interval, 0)
        removal = f", stale rows removed: {deleted}" if deleted else ""
        print(
            f"  {interval:>5}: {planned} buckets planned, {ds.written[interval]} rows{removal}"
        )
        results = ds.results.get(interval, [])
        sample = results[:show] + (
            results[-show:] if len(results) > 2 * show else results[show:]
        )
        for r in sample:
            print(
                f"         {r.bucket_start.isoformat()} .. {r.bucket_end.isoformat()}"
                f"{' (provisional)' if r.provisional else ''}: n={r.count_total}/"
                f"{r.count_accepted} expected={format_number(r.expected_count)} "
                f"coverage={format_number(r.coverage)} gap={format_number(r.max_gap)} "
                f"sum={format_number(r.sum_value)} min={format_number(r.min_value)} "
                f"max={format_number(r.max_value)} avg={format_number(r.avg_value)} q={r.result_quality}"
            )


def print_report(report: CycleReport, show: int) -> None:
    """Print the cycle report; in test_only also the first and last results per interval."""
    if report.skipped:
        print(
            "\nanother aggregation cycle is running (service or manual run): nothing done"
        )
        return
    print(
        f"\nwatermark {report.watermark.isoformat()} (previous "
        f"{report.previous_watermark.isoformat() if report.previous_watermark else None})"
        f"{' - TEST ONLY, nothing written' if report.test_only else ''}"
    )
    for ds in report.datastreams:
        print_datastream(ds, show)
    if report.test_only:
        print("\ntest only: watermark not saved")
    else:
        print(
            f"\nwatermark {'saved' if report.watermark_saved else 'NOT saved (some Datastreams failed)'}"
        )


def main(argv=None) -> int:
    """Entry point: run one cycle; exit code 0 if every Datastream succeeded."""
    parser = argparse.ArgumentParser(
        prog="python -m service.run",
        description="Run one aggregation cycle.",
    )
    parser.add_argument(
        "--test-only",
        action="store_true",
        help="calculate without writing anything",
    )
    parser.add_argument(
        "--datastream-id",
        type=int,
        action="append",
        help="only these Datastreams (test only)",
    )
    parser.add_argument(
        "--show",
        type=int,
        default=2,
        help="test only: first and last results printed per interval",
    )
    args = parser.parse_args(argv)
    if args.datastream_id and not args.test_only:
        parser.error("--datastream-id needs --test-only")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    changes = settings.change_detection()
    logging.info(settings.describe_changes(changes))
    client = settings.make_client()
    store = Store.connect(settings.database_dsn())
    try:
        report = run_cycle(
            store,
            Source(client, settings.page_size()),
            test_only=args.test_only,
            datastream_ids=args.datastream_id,
            changes=changes,
        )
    finally:
        store.close()
        client.close()
    print_report(report, args.show)
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
