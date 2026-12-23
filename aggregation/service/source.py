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

The client follows server continuations for Datastream Observation collections.
Filtering on systemTimeValidity requires versioning on istSOS4.
"""

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from istsos4_client import Client
from istsos4_client.models import Datastream
from istsos4_client.models import Observation as ApiObservation
from service.calculation import NO_DATA_VALUE, Observation, parse_sampling_frequency
from service.quality import DATA_NO_DATA

OBSERVATION_FIELDS = "@iot.id,phenomenonTime,result,resultQuality"


class SourceError(Exception):
    """Source data that the service cannot use."""


@dataclass(frozen=True)
class DatastreamInfo:
    """What the service needs of a Datastream."""

    datastream_id: int
    sampling_step: timedelta | None  # None when samplingFrequency is not set
    constraint_count: int
    virtual_definition: dict | None = None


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
        """Sampling, quality and virtual definition from one Datastream response."""
        datastream = self.client.get(Datastream, datastream_id)
        properties = datastream.properties or {}
        definition = properties.get("virtual")
        if "virtual" in properties and not isinstance(definition, dict):
            raise SourceError(
                f"Datastream {datastream_id} has an invalid virtual definition"
            )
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
            definition,
        )

    def read_observations(
        self, datastream_id: int, query: str, *, virtual: bool = False
    ) -> list[Observation]:
        """Read a Datastream's matching observations in time order."""
        return [
            Observation(
                instant_of(item.phenomenon_time),
                None
                if virtual
                and item.result == NO_DATA_VALUE
                and item.result_quality == DATA_NO_DATA
                else item.result,
                item.result_quality,
            )
            for item in self.client.iter(
                ApiObservation,
                parent=f"Datastreams({datastream_id})",
                filter=query,
                select=OBSERVATION_FIELDS,
                orderby="phenomenonTime asc",
                top=self.page_size,
            )
        ]

    def observations(
        self,
        datastream_id: int,
        first: datetime,
        last: datetime,
        *,
        virtual: bool = False,
    ) -> list[Observation]:
        """Read inclusively. Virtual rows belong to buckets by their start time."""
        time_field = "lower(phenomenonTime)" if virtual else "phenomenonTime"
        return self.read_observations(
            datastream_id,
            f"{time_field} ge {api_time(first)} and {time_field} le {api_time(last)}",
            virtual=virtual,
        )

    def changed_observations(
        self, datastream_id: int, since: datetime, until: datetime
    ) -> list[Observation]:
        """Physical observations whose current version was written in (since, until]."""
        return self.read_observations(
            datastream_id,
            f"lower(systemTimeValidity) gt {api_time(since)} "
            f"and lower(systemTimeValidity) le {api_time(until)}",
        )

    def edge_time(
        self,
        datastream_id: int,
        order: str,
        until: datetime | None,
        *,
        virtual: bool = False,
    ) -> datetime | None:
        """Start of the first or last observation in the requested window."""
        time_field = "lower(phenomenonTime)" if virtual else "phenomenonTime"
        for item in self.client.iter(
            ApiObservation,
            parent=f"Datastreams({datastream_id})",
            filter=f"{time_field} le {api_time(until)}" if until is not None else None,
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
        self,
        datastream_id: int,
        until: datetime | None = None,
        *,
        virtual: bool = False,
    ) -> datetime | None:
        """phenomenonTime of the latest observation, optionally not after until."""
        return self.edge_time(
            datastream_id, "phenomenonTime desc", until, virtual=virtual
        )
