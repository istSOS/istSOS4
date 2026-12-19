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

"""Aggregation service.

Runs the aggregation cycle on a cron schedule: by default "3-59/10 * * * *",
every 10 minutes at minute 3 (10:03, 10:13, 10:23, ...). Each cycle opens a new API client and a
new database connection and closes them at the end, so a database or API
restart only costs the cycles that fail while it is down.

    python -m service.service

Environment (besides those in settings.py):
    AGGREGATION_SCHEDULE         cron expression, five fields: minute hour day-of-month
                                 month day-of-week (default "3-59/10 * * * *"); the
                                 hour fields follow the timezone of the process (UTC
                                 in the container unless TZ is set)
    AGGREGATION_RUN_ON_STARTUP   true: also run one cycle as soon as the service starts (default false)
    AGGREGATION_LOG_LEVEL        DEBUG, INFO, WARNING, ERROR (default INFO)

VERSIONING and the windows used without it (AGGREGATION_LOOKBACK,
AGGREGATION_DAILY_LOOKBACK) are read at startup; the mode is logged.

A failed Datastream keeps its checkpoint and retries in the next cycle; other
Datastreams retain their progress. If a cycle lasts longer than the interval, the missed
times are skipped and the service waits for the next one. SIGTERM or SIGINT
stop the service after the current cycle; if the process is killed during a
cycle, results already committed stay and the next start repeats the cycle.
"""

import logging
import signal
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from functools import partial

from croniter import croniter
from service import settings
from service.cycle import ChangeDetection, CycleReport, run_cycle
from service.source import Source
from service.store import Store

logger = logging.getLogger("aggregation")

LONGEST_WAIT = 60.0  # seconds; the clock is checked again at least this often
DEFAULT_SCHEDULE = "3-59/10 * * * *"


@dataclass(frozen=True)
class Schedule:
    """Cycle times as a cron expression: minute hour day-of-month month day-of-week."""

    expression: str = DEFAULT_SCHEDULE

    def __post_init__(self):
        """Check the expression: five cron fields (or an alias such as @hourly), no seconds."""
        text = self.expression.strip()
        fields = text.split()
        if not (
            len(fields) == 5 or (len(fields) == 1 and text.startswith("@"))
        ) or not croniter.is_valid(text):
            raise ValueError(
                f"not a five-field cron expression: {self.expression!r}"
            )

    def next_run(self, now: datetime) -> datetime:
        """First cycle time strictly after now, in the timezone of now."""
        return croniter(self.expression.strip(), now).get_next(datetime)


def local_now() -> datetime:
    """Current time in the process timezone, timezone aware (also used in the log lines)."""
    return datetime.now().astimezone()


class Service:
    """Scheduling loop around one cycle function."""

    def __init__(
        self,
        schedule: Schedule,
        cycle,
        run_on_startup: bool = False,
        now=local_now,
        sleep=None,
    ):
        """cycle: function without arguments that runs one cycle (its exceptions are logged).

        now and sleep (seconds) can be replaced in tests; by default sleeping
        ends early when a stop is requested.
        """
        self.schedule = schedule
        self.cycle = cycle
        self.run_on_startup = run_on_startup
        self.now = now
        self.stop_event = threading.Event()
        self.sleep = sleep or self.stop_event.wait

    def stop(self) -> None:
        """Ask the loop to end; a running cycle is completed first."""
        self.stop_event.set()

    def wait_until(self, moment: datetime) -> bool:
        """Sleep until moment; False if a stop was requested in the meantime."""
        while not self.stop_event.is_set():
            remaining = (moment - self.now()).total_seconds()
            if remaining <= 0:
                return True
            self.sleep(min(remaining, LONGEST_WAIT))
        return False

    def run_once(self) -> None:
        """Run one cycle; an exception is logged and does not stop the service."""
        try:
            self.cycle()
        except Exception:
            logger.exception("aggregation cycle failed")

    def run(self) -> None:
        """Loop until stopped: optional cycle at startup, then one at each scheduled time."""
        logger.info(
            "service started: schedule '%s', run on startup %s",
            self.schedule.expression,
            self.run_on_startup,
        )
        if self.run_on_startup:
            self.run_once()
        while not self.stop_event.is_set():
            moment = self.schedule.next_run(self.now())
            logger.info("next cycle at %s", moment.isoformat())
            if not self.wait_until(moment):
                break
            self.run_once()
        logger.info("service stopped")


def log_report(report: CycleReport, seconds: float) -> None:
    """One summary line per cycle (details are logged by the cycle itself)."""
    if report.skipped:
        logger.warning("cycle skipped: another aggregation cycle is running")
        return
    failed = [ds.datastream_id for ds in report.datastreams if ds.error]
    rows = sum(sum(ds.written.values()) for ds in report.datastreams)
    if failed:
        logger.error(
            "cycle finished in %.1f s: %d datastreams, failed %s, %d rows written, global watermark NOT saved; successful checkpoints saved",
            seconds,
            len(report.datastreams),
            failed,
            rows,
        )
    else:
        logger.info(
            "cycle finished in %.1f s: %d datastreams, %d rows written, watermark %s",
            seconds,
            len(report.datastreams),
            rows,
            report.watermark.isoformat(),
        )


def one_cycle(changes: ChangeDetection) -> None:
    """Run one cycle with a new API client and database connection."""
    started = time.monotonic()
    client = settings.make_client()
    try:
        store = Store.connect(settings.database_dsn())
        try:
            report = run_cycle(
                store,
                Source(client, settings.page_size()),
                changes=changes,
            )
        finally:
            store.close()
    finally:
        client.close()
    log_report(report, time.monotonic() - started)


def main() -> int:
    """Entry point: read the environment, install the signal handlers, run the loop."""
    level = settings.env_value(
        "AGGREGATION_LOG_LEVEL", required=False, default="INFO"
    ).upper()
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stdout,
    )
    try:
        schedule = Schedule(
            settings.env_value(
                "AGGREGATION_SCHEDULE",
                required=False,
                default=DEFAULT_SCHEDULE,
            )
            or DEFAULT_SCHEDULE
        )
    except ValueError as error:
        sys.exit(f"Invalid schedule: {error}")
    settings.env_value(
        "AGGREGATION_API_URL"
    )  # fail at startup, not at the first cycle
    settings.database_dsn()
    changes = settings.change_detection()
    logger.info(settings.describe_changes(changes))
    service = Service(
        schedule,
        partial(one_cycle, changes),
        run_on_startup=settings.env_flag("AGGREGATION_RUN_ON_STARTUP"),
    )

    def request_stop(signal_number, frame):
        """Signal handler: stop after the current cycle."""
        logger.info(
            "%s received: stopping after the current cycle",
            signal.Signals(signal_number).name,
        )
        service.stop()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    service.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
