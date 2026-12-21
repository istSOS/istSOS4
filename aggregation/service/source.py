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

"""Source data.

Reads observations and Datastream metadata through the istSOS4 API
(istsos4-client). Read-only. No $as_of and no from/to.

Pages are read by phenomenonTime (each page starts from the last time of the
previous one) instead of following @iot.nextLink: the API builds nextLink with
its public HOSTNAME, which may not be reachable from the service (e.g. inside
Docker). Observations are deduplicated by @iot.id. Filtering on
systemTimeValidity needs versioning enabled on istSOS4.
"""

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from istsos4_client import Client
from istsos4_client.models import Datastream
from istsos4_client.models import Observation as ApiObservation
from service.calculation import Observation, parse_sampling_frequency

OBSERVATION_FIELDS = "@iot.id,phenomenonTime,result,resultQuality"


class SourceError(Exception):
    """Source data that the service cannot use."""


@dataclass(frozen=True)
class DatastreamInfo:
    """What the service needs of a Datastream."""

    datastream_id: int
    sampling_step: timedelta | None  # None when samplingFrequency is not set
    constraint_count: int


def api_time(instant: datetime) -> str:
    """Instant as UTC ISO 8601 text for $filter (microseconds only when present)."""
    if instant.tzinfo is None:
        raise ValueError("instant must be timezone-aware")
    value = instant.astimezone(timezone.utc)
    pattern = (
        "%Y-%m-%dT%H:%M:%S.%fZ" if value.microsecond else "%Y-%m-%dT%H:%M:%SZ"
    )
    return value.strftime(pattern)


def instant_of(phenomenon_time) -> datetime:
    """The instant of a phenomenonTime; the start for an interval."""
    return getattr(phenomenon_time, "start", phenomenon_time)


def interval_end_of(phenomenon_time) -> datetime | None:
    """The end of an interval phenomenonTime, or None for an instant."""
    return getattr(phenomenon_time, "end", None)


def constraints_list(value) -> list:
    """properties.constraints as a list (it may be stored as a JSON string)."""
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError as error:
            raise SourceError(
                "properties.constraints is not valid JSON"
            ) from error
    if not isinstance(value, list):
        raise SourceError("properties.constraints must be a list")
    return value


class Source:
    """Reads from the istSOS4 API with an istsos4-client Client."""

    def __init__(self, client: Client, page_size: int = 1000):
        """client: logged-in istsos4-client Client; page_size: observations per page."""
        self.client = client
        self.page_size = page_size

    def datastream_info(self, datastream_id: int) -> DatastreamInfo:
        """samplingFrequency and number of constraints from the Datastream properties."""
        datastream = self.client.get(Datastream, datastream_id)
        properties = datastream.properties or {}
        frequency = properties.get("samplingFrequency")
        try:
            step = (
                parse_sampling_frequency(frequency)
                if frequency is not None
                else None
            )
        except ValueError as error:
            raise SourceError(
                f"Datastream {datastream_id}: {error}"
            ) from error
        return DatastreamInfo(
            datastream_id,
            step,
            len(constraints_list(properties.get("constraints"))),
        )

    def read_page(self, query: str) -> list:
        """One page of at most page_size observations; @iot.nextLink is never followed."""
        items = []
        for item in self.client.iter_list(
            ApiObservation,
            filter=query,
            select=OBSERVATION_FIELDS,
            orderby="phenomenonTime asc",
            top=self.page_size,
        ):
            items.append(item)
            if len(items) == self.page_size:
                break  # stop before the client requests the next page
        return items

    def read_observations(self, query: str) -> list[Observation]:
        """Observations matching a $filter, in time order, without duplicates.

        Each page starts from the last phenomenonTime of the previous one
        ("ge", so observations sharing that time are read again and skipped).
        Reading ends with a page that brings nothing new, not with a short
        page, so a server limit on $top lower than page_size loses no data.
        """
        seen = set()
        result = []
        cursor = None
        while True:
            page_query = (
                query
                if cursor is None
                else f"{query} and phenomenonTime ge {api_time(cursor)}"
            )
            page = self.read_page(page_query)
            added = 0
            for item in page:
                if item.iot_id in seen:
                    continue
                seen.add(item.iot_id)
                result.append(
                    Observation(
                        instant_of(item.phenomenon_time),
                        item.result,
                        item.result_quality,
                        interval_end_of(item.phenomenon_time),
                    )
                )
                added += 1
            if added == 0:
                if len(page) == self.page_size:
                    raise SourceError(
                        f"More than {self.page_size} observations share one phenomenonTime; raise the page size"
                    )
                return result
            cursor = instant_of(page[-1].phenomenon_time)

    def observations(
        self, datastream_id: int, first: datetime, last: datetime
    ) -> list[Observation]:
        """Observations with phenomenonTime in [first, last] (the calculation applies the closure)."""
        return self.read_observations(
            f"Datastream/@iot.id eq {datastream_id} "
            f"and phenomenonTime ge {api_time(first)} "
            f"and phenomenonTime le {api_time(last)}"
        )

    def changed_observations(
        self, datastream_id: int, since: datetime, until: datetime
    ) -> list[Observation]:
        """Observations whose current version was written in (since, until]; needs versioning."""
        return self.read_observations(
            f"Datastream/@iot.id eq {datastream_id} "
            f"and lower(systemTimeValidity) gt {api_time(since)} "
            f"and lower(systemTimeValidity) le {api_time(until)}"
        )

    def edge_time(
        self, datastream_id: int, order: str, until: datetime | None
    ) -> datetime | None:
        """phenomenonTime of the first observation in the given order, optionally not after until."""
        query = f"Datastream/@iot.id eq {datastream_id}"
        if until is not None:
            query += f" and phenomenonTime le {api_time(until)}"
        for item in self.client.iter_list(
            ApiObservation,
            filter=query,
            select="phenomenonTime",
            orderby=order,
            top=1,
        ):
            return instant_of(item.phenomenon_time)
        return None

    def first_observation_time(self, datastream_id: int) -> datetime | None:
        """phenomenonTime of the oldest observation."""
        return self.edge_time(datastream_id, "phenomenonTime asc", None)

    def last_observation_time(
        self, datastream_id: int, until: datetime | None = None
    ) -> datetime | None:
        """phenomenonTime of the latest observation, optionally not after until."""
        return self.edge_time(datastream_id, "phenomenonTime desc", until)
