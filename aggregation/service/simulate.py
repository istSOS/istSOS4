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

"""Data simulator (development only).

Writes fake live observations through the istSOS4 API, to watch the service
recalculate as if sensors were sending data:

- sampled Datastream: one observation per samplingFrequency slot, at minute
  0, 10, 20, ... (before the service cycle at minute 3); the value follows a
  random walk starting from the last stored value;
- event Datastream: at each tick, with some probability, a few "tips" at
  random instants of the last 10 minutes, each with the value of the last
  stored observation (e.g. 0.2 mm).

resultQuality is copied from the last observation of each Datastream and sent
as JSON text (the API passes non-object values straight to a jsonb column, so
a number like 100 must be sent as "100"); the FeatureOfInterest is not sent:
the API takes it from the Datastream.

    python -m service.simulate --sampled 7 --event 17
    python -m service.simulate --sampled 7 --event 17 --once

Environment: AGGREGATION_API_URL and the credentials, as in settings.py
(from the host the API URL is the public one, e.g. http://localhost:8018/istsos4/v1.1).
Stop with Ctrl+C. It writes real observations: use it only on a development instance.
"""

import argparse
import json
import random
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

from istsos4_client.models import Observation as ApiObservation
from service import settings
from service.service import Schedule, local_now
from service.source import Source, instant_of

COMMIT_MESSAGE = "aggregation simulator"
DEFAULT_SAMPLED_VALUE = 10.0
DEFAULT_TIP_VALUE = 0.2


class SimulatorError(Exception):
    """A write refused by the API, with the payload that was sent."""


@dataclass
class Template:
    """What a new observation copies from the last stored one."""

    datastream_id: int
    value: float | None
    result_quality: object
    last_time: datetime | None  # phenomenonTime of the last stored observation

    def describe(self) -> str:
        """One line for the startup report."""
        last = (
            self.last_time.isoformat() if self.last_time else "no observations"
        )
        return (
            f"ds {self.datastream_id}: last {last}, value {self.value}, "
            f"resultQuality {self.result_quality!r}"
        )


def last_template(client, datastream_id: int) -> Template:
    """Value, resultQuality and phenomenonTime of the last observation of a Datastream."""
    for item in client.iter_list(
        ApiObservation,
        filter=f"Datastream/@iot.id eq {datastream_id}",
        select="phenomenonTime,result,resultQuality",
        orderby="phenomenonTime desc",
        top=1,
    ):
        value = item.result if isinstance(item.result, (int, float)) else None
        return Template(
            datastream_id,
            value,
            item.result_quality,
            instant_of(item.phenomenon_time),
        )
    return Template(datastream_id, None, None, None)


def sampled_times(
    previous: datetime | None, current: datetime, step: timedelta
) -> list[datetime]:
    """Slot times in (previous, current] aligned to step; only current's slot on the first tick."""
    epoch = datetime(
        2000, 1, 3, tzinfo=current.tzinfo
    )  # a Monday at midnight, local offset
    last = epoch + (current - epoch) // step * step
    if previous is None:
        return [last]
    times = []
    moment = last
    while moment > previous:
        times.append(moment)
        moment -= step
    return sorted(times)


def next_value(rng: random.Random, value: float, noise: float) -> float:
    """Random walk step, rounded to two decimals."""
    return round(value + rng.uniform(-noise, noise), 2)


def random_tips(
    rng: random.Random,
    end: datetime,
    minutes: int,
    probability: float,
    max_tips: int,
) -> list[datetime]:
    """Random tip instants in (end - minutes, end], whole seconds, or none."""
    if rng.random() >= probability:
        return []
    count = rng.randint(1, max_tips)
    seconds = rng.sample(range(0, minutes * 60), count)
    return sorted(end - timedelta(seconds=second) for second in seconds)


def api_quality(value):
    """resultQuality as the API accepts it: None, or JSON text (100 -> "100")."""
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value)


def post(client, template: Template, moment: datetime, value: float) -> int:
    """Write one observation; returns its @iot.id."""
    observation = ApiObservation(
        phenomenonTime=moment,
        result=value,
        resultQuality=api_quality(template.result_quality),
        Datastream=template.datastream_id,
    )
    try:
        created = client.post(observation, commit_message=COMMIT_MESSAGE)
    except Exception as error:
        payload = json.dumps(observation.serialize(), default=str)
        raise SimulatorError(f"{error}\n  sent: {payload}") from None
    return created.iot_id


class Simulator:
    """State between ticks: last sampled value and time of the previous tick."""

    def __init__(self, client, args, rng: random.Random):
        """Read the templates and the sampling step once."""
        self.client = client
        self.args = args
        self.rng = rng
        self.previous = None
        self.sampled = (
            last_template(client, args.sampled) if args.sampled else None
        )
        self.event = last_template(client, args.event) if args.event else None
        self.step = timedelta(minutes=args.every)
        if self.sampled:
            info = Source(client).datastream_info(args.sampled)
            self.step = info.sampling_step or self.step
            if self.sampled.value is None:
                self.sampled.value = DEFAULT_SAMPLED_VALUE
        if self.event:
            self.event.value = (
                args.tip_value or self.event.value or DEFAULT_TIP_VALUE
            )

    def tick(self, now: datetime) -> None:
        """Write the observations of one tick and print them."""
        if self.sampled:
            for moment in sampled_times(self.previous, now, self.step):
                if self.sampled.last_time and moment <= self.sampled.last_time:
                    continue  # slot already stored (e.g. --once run twice)
                self.sampled.value = next_value(
                    self.rng, self.sampled.value, self.args.noise
                )
                iot_id = post(
                    self.client, self.sampled, moment, self.sampled.value
                )
                self.sampled.last_time = moment
                print(
                    f"{now:%H:%M} sampled ds {self.sampled.datastream_id}: {moment.isoformat()} = {self.sampled.value} (id {iot_id})"
                )
        if self.event:
            tips = random_tips(
                self.rng,
                now,
                self.args.every,
                self.args.event_probability,
                self.args.max_tips,
            )
            for moment in tips:
                iot_id = post(
                    self.client, self.event, moment, self.event.value
                )
                print(
                    f"{now:%H:%M} event ds {self.event.datastream_id}: {moment.isoformat()} = {self.event.value} (id {iot_id})"
                )
            if not tips:
                print(
                    f"{now:%H:%M} event ds {self.event.datastream_id}: no tips"
                )
        self.previous = now


def build_parser() -> argparse.ArgumentParser:
    """Command line options."""
    parser = argparse.ArgumentParser(
        prog="python -m service.simulate",
        description="Write fake live observations (development only).",
    )
    parser.add_argument("--sampled", type=int, help="sampled Datastream id")
    parser.add_argument("--event", type=int, help="event Datastream id")
    parser.add_argument(
        "--every",
        type=int,
        default=10,
        help="minutes between ticks, a divisor of 60 (default 10)",
    )
    parser.add_argument(
        "--noise",
        type=float,
        default=0.5,
        help="largest change of the sampled value per slot (default 0.5)",
    )
    parser.add_argument(
        "--event-probability",
        type=float,
        default=0.4,
        help="chance of tips in a tick (default 0.4)",
    )
    parser.add_argument(
        "--max-tips",
        type=int,
        default=5,
        help="largest number of tips in a tick (default 5)",
    )
    parser.add_argument(
        "--tip-value",
        type=float,
        help="value of each tip (default: the last event observation, else 0.2)",
    )
    parser.add_argument(
        "--seed", type=int, help="random seed, to repeat a run"
    )
    parser.add_argument(
        "--once", action="store_true", help="one tick now and exit"
    )
    return parser


def main(argv=None) -> int:
    """Entry point: one tick with --once, otherwise one tick at each scheduled time until Ctrl+C."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.sampled and not args.event:
        parser.error("give --sampled, --event or both")
    if not 0 <= args.event_probability <= 1:
        parser.error("--event-probability must be between 0 and 1")
    if not 1 <= args.max_tips <= args.every * 60:
        parser.error("--max-tips must be between 1 and the seconds of a tick")
    schedule = Schedule(f"*/{args.every} * * * *")
    client = settings.make_client()
    try:
        simulator = Simulator(client, args, random.Random(args.seed))
        for template in (simulator.sampled, simulator.event):
            if template:
                print(f"copying from {template.describe()}")
        if args.once:
            try:
                simulator.tick(local_now().replace(second=0, microsecond=0))
            except SimulatorError as error:
                print(f"write failed: {error}", file=sys.stderr)
                return 1
            return 0
        print(f"writing on schedule '{schedule.expression}', Ctrl+C to stop")
        while True:
            moment = schedule.next_run(local_now())
            time.sleep(max(0.0, (moment - local_now()).total_seconds()))
            try:
                simulator.tick(moment)
            except (
                Exception
            ) as error:  # keep simulating: the next tick retries the sampled slots
                print(f"{moment:%H:%M} write failed: {error}", file=sys.stderr)
    except KeyboardInterrupt:
        print("\nstopped")
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
