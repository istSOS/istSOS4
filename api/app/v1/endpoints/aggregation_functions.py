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

"""Shared helpers for the aggregation configuration endpoints (/Aggregations).

A configuration tells the aggregation service how to aggregate one Datastream
(table aggregation.datastream_configuration, created by
database/istsos_aggregation.sql). The endpoints only store the
configuration; the service runs separately and reads it at every cycle.

Configurations are created and deleted, not edited: to change one, delete it
and create it again (the service then recalculates the Datastream from the
start). The only change allowed is "enabled", to stop and resume updating a
Datastream (e.g. a dismissed station) while its results stay readable.
"""

import json
import math
import re
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app import AUTHORIZATION, HOSTNAME, POSTGRES_PORT_WRITE, SUBPATH, VERSION
from app.db.asyncpg_db import get_pool, get_pool_w
from app.v1.endpoints.exceptions import (
    BadRequest,
    Conflict,
    Forbidden,
    NotFound,
    ServiceUnavailable,
)
from fastapi import Depends, Header
from fastapi.encoders import jsonable_encoder

TABLE = "aggregation.datastream_configuration"
SCHEMA_FILE = "database/istsos_aggregation.sql"
MAX_ID = 9223372036854775807
MAX_INT = 2147483647
MAX_CONSTRAINTS = 29

# API name -> column. Identifiers interpolated into SQL come only from here.
COLUMNS = {
    "datastreamId": "datastream_id",
    "enabled": "enabled",
    "mode": "mode",
    "referenceDatastreamId": "reference_datastream_id",
    "ignoreQuality": "ignore_quality",
    "minInputQuality": "min_input_quality",
    "forceQuality": "force_quality",
    "minCoverage": "min_coverage",
    "maxConsecutiveMissing": "max_consecutive_missing",
    "boundaryMode": "boundary_mode",
    "label": "label",
    "bucketTimezone": "bucket_timezone",
    "utcOffsetMinutes": "utc_offset_minutes",
    "startTime": "start_time",
    "endTime": "end_time",
    "missingValues": "missing_values",
}
# Values used when a property is left out of the payload.
DEFAULTS = {
    "enabled": True,
    "mode": "sampled",
    "referenceDatastreamId": None,
    "ignoreQuality": False,
    "forceQuality": None,
    "minCoverage": None,
    "maxConsecutiveMissing": None,
    "boundaryMode": "right_closed",
    "label": "right",
    "bucketTimezone": None,
    "utcOffsetMinutes": 60,
    "startTime": None,
    "endTime": None,
    "missingValues": [-999.9],
}
REQUIRED = ("datastreamId", "minInputQuality")
NOT_NULL = (
    "datastreamId",
    "enabled",
    "mode",
    "ignoreQuality",
    "minInputQuality",
    "boundaryMode",
    "label",
    "utcOffsetMinutes",
    "missingValues",
)
PATCH_KEYS = {"enabled"}

# Fixed ISO 8601 duration as the service accepts it (no months or years).
DURATION_PATTERN = re.compile(
    r"^P(?:(?P<days>\d+)D)?(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?"
    r"(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?$"
)

user = Header(default=None, include_in_schema=False)
if AUTHORIZATION:
    from app.oauth import get_current_user

    user = Depends(get_current_user)
pool_dependency = Depends(get_pool_w if POSTGRES_PORT_WRITE else get_pool)


def require_administrator(current_user):
    """Only administrators manage aggregation configurations."""
    if AUTHORIZATION and (
        current_user is None or current_user.get("role") != "administrator"
    ):
        raise Forbidden()


def validate_allowed_keys(payload, allowed):
    """The payload is a JSON object with only the given properties."""
    if not isinstance(payload, dict):
        raise BadRequest("Payload must be a JSON object.")
    unknown = payload.keys() - allowed
    if unknown:
        raise BadRequest(
            "Invalid or read-only properties: " + ", ".join(sorted(unknown))
        )


def parse_boolean(value, name):
    """A JSON boolean."""
    if type(value) is not bool:
        raise BadRequest(f"'{name}' must be a boolean.")
    return value


def parse_integer(value, name, minimum, maximum):
    """A JSON integer within [minimum, maximum] (booleans and floats are refused)."""
    if type(value) is not int or not minimum <= value <= maximum:
        raise BadRequest(
            f"'{name}' must be an integer between {minimum} and {maximum}."
        )
    return value


def parse_number(value, name):
    """A finite JSON number."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BadRequest(f"'{name}' must be a finite number.")
    try:
        result = float(value)
    except (OverflowError, ValueError):
        raise BadRequest(f"'{name}' must be a finite number.") from None
    if not math.isfinite(result):
        raise BadRequest(f"'{name}' must be a finite number.")
    return result


def parse_choice(value, name, choices):
    """One of the given strings."""
    if value not in choices:
        raise BadRequest(
            f"'{name}' must be one of: "
            + ", ".join(f"'{c}'" for c in choices)
            + "."
        )
    return value


def parse_datetime(value, name):
    """ISO 8601 datetime with a timezone, returned in UTC."""
    message = f"'{name}' must be an ISO 8601 datetime with a timezone."
    if not isinstance(value, str):
        raise BadRequest(message)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise BadRequest(message) from None
    if parsed.tzinfo is None:
        raise BadRequest(message)
    return parsed.astimezone(UTC)


def parse_bucket_timezone(value):
    """Optional IANA timezone name; None keeps the fixed UTC offset."""
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise BadRequest(
            "'bucketTimezone' must be a valid IANA timezone name."
        )
    try:
        ZoneInfo(value)
    except (ValueError, ZoneInfoNotFoundError):
        raise BadRequest(
            "'bucketTimezone' must be a valid IANA timezone name."
        ) from None
    return value


def parse_sampling_frequency(value):
    """samplingFrequency of a Datastream as a positive fixed duration, or None if not valid."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    match = DURATION_PATTERN.match(text)
    if not match or text in ("P", "PT") or text.endswith("T"):
        return None
    parts = {
        key: float(number)
        for key, number in match.groupdict().items()
        if number
    }
    step = timedelta(**parts)
    return step if step > timedelta(0) else None


# Length of the fixed intervals. Months and years are always aggregated.
FIXED_INTERVALS = {
    "PT10M": timedelta(minutes=10),
    "PT1H": timedelta(hours=1),
    "P1D": timedelta(days=1),
    "P7D": timedelta(days=7),
}


def skipped_interval(mode, sampling_step, interval):
    """True when the service does not aggregate interval for the Datastream.

    A sampled series skips the intervals not longer than its samplingFrequency
    (a 10-minute series starts at 1 hour): each bucket would hold at most one
    value, the same as the Observations. Event series keep every interval.
    Same rule as intervals_for in the aggregation service.
    """
    return (
        mode == "sampled"
        and sampling_step is not None
        and interval in FIXED_INTERVALS
        and FIXED_INTERVALS[interval] <= sampling_step
    )


def constraint_count(properties):
    """Number of quality checks in properties.constraints (it may be a JSON string)."""
    constraints = (properties or {}).get("constraints")
    if constraints is None:
        return 0
    if isinstance(constraints, str):
        try:
            constraints = json.loads(constraints)
        except json.JSONDecodeError:
            raise BadRequest(
                "The Datastream properties.constraints is not valid JSON."
            ) from None
    if not isinstance(constraints, list):
        raise BadRequest(
            "The Datastream properties.constraints must be a list."
        )
    return len(constraints)


def validate_create_payload(payload):
    """Check a POST payload and return every column value, defaults included.

    Checks that need the database (Datastreams, samplingFrequency, constraints)
    are in check_datastreams.
    """
    validate_allowed_keys(payload, COLUMNS.keys())
    for key in REQUIRED:
        if key not in payload:
            raise BadRequest(f"'{key}' is required.")
    for key in NOT_NULL:
        if key in payload and payload[key] is None:
            raise BadRequest(f"'{key}' cannot be null.")
    values = DEFAULTS | payload

    values["datastreamId"] = parse_integer(
        values["datastreamId"], "datastreamId", 1, MAX_ID
    )
    values["enabled"] = parse_boolean(values["enabled"], "enabled")
    values["ignoreQuality"] = parse_boolean(
        values["ignoreQuality"], "ignoreQuality"
    )
    values["mode"] = parse_choice(values["mode"], "mode", ("sampled", "event"))
    values["minInputQuality"] = parse_integer(
        values["minInputQuality"], "minInputQuality", 0, 3
    )
    values["boundaryMode"] = parse_choice(
        values["boundaryMode"], "boundaryMode", ("right_closed", "left_closed")
    )
    values["label"] = parse_choice(values["label"], "label", ("right", "left"))
    values["utcOffsetMinutes"] = parse_integer(
        values["utcOffsetMinutes"], "utcOffsetMinutes", -840, 840
    )
    values["bucketTimezone"] = parse_bucket_timezone(values["bucketTimezone"])

    if values["forceQuality"] is not None:
        values["forceQuality"] = parse_integer(
            values["forceQuality"], "forceQuality", 0, MAX_ID
        )
    if values["minCoverage"] is not None:
        values["minCoverage"] = parse_number(
            values["minCoverage"], "minCoverage"
        )
        if not 0 < values["minCoverage"] <= 1:
            raise BadRequest(
                "'minCoverage' must be greater than 0 and at most 1."
            )
    if values["maxConsecutiveMissing"] is not None:
        values["maxConsecutiveMissing"] = parse_integer(
            values["maxConsecutiveMissing"],
            "maxConsecutiveMissing",
            0,
            MAX_INT,
        )

    reference = values["referenceDatastreamId"]
    if values["mode"] == "event":
        if reference is None:
            raise BadRequest("mode='event' requires 'referenceDatastreamId'.")
        values["referenceDatastreamId"] = parse_integer(
            reference, "referenceDatastreamId", 1, MAX_ID
        )
        if values["referenceDatastreamId"] == values["datastreamId"]:
            raise BadRequest(
                "'referenceDatastreamId' must differ from 'datastreamId'."
            )
        if (
            values["minCoverage"] is not None
            or values["maxConsecutiveMissing"] is not None
        ):
            raise BadRequest(
                "'minCoverage' and 'maxConsecutiveMissing' are only for mode='sampled'."
            )
    elif reference is not None:
        raise BadRequest("'referenceDatastreamId' is only for mode='event'.")

    for key in ("startTime", "endTime"):
        if values[key] is not None:
            values[key] = parse_datetime(values[key], key)
    if (
        values["startTime"] is not None
        and values["endTime"] is not None
        and values["startTime"] >= values["endTime"]
    ):
        raise BadRequest("'startTime' must be before 'endTime'.")

    missing = values["missingValues"]
    if not isinstance(missing, list):
        raise BadRequest("'missingValues' must be an array of finite numbers.")
    values["missingValues"] = [
        parse_number(item, "missingValues") for item in missing
    ]
    return values


def validate_patch_payload(payload):
    """A PATCH may only change 'enabled'; returns the new value."""
    if not isinstance(payload, dict):
        raise BadRequest("Payload must be a JSON object.")
    other = payload.keys() - PATCH_KEYS
    if other:
        raise BadRequest(
            "Only 'enabled' can be changed (not: "
            + ", ".join(sorted(other))
            + "). "
            "To change the configuration, delete it and create it again."
        )
    if "enabled" not in payload:
        raise BadRequest("PATCH must contain 'enabled'.")
    return parse_boolean(payload["enabled"], "enabled")


async def ensure_configuration_available(connection):
    """Back to the pool owner role, then 503 if the aggregation schema is not installed.

    asyncpg runs RESET ALL when a connection goes back to the pool, but RESET ALL
    does not reset SET ROLE: a pooled connection can still carry the role of an
    earlier request, which cannot read the configuration.
    """
    await connection.execute("RESET ROLE;")
    if not await connection.fetchval(
        "SELECT to_regclass($1) IS NOT NULL;", TABLE
    ):
        raise ServiceUnavailable(
            f"Aggregation configuration storage is not installed. Apply {SCHEMA_FILE}."
        )


async def datastream_properties(connection, datastream_id, name):
    """properties of a Datastream as a dict; 400 if the Datastream does not exist."""
    row = await connection.fetchrow(
        'SELECT properties FROM sensorthings."Datastream" WHERE id=$1;',
        datastream_id,
    )
    if row is None:
        raise BadRequest(
            f"'{name}' references a Datastream that does not exist."
        )
    properties = row["properties"]
    if isinstance(properties, str):
        properties = json.loads(properties)
    return properties or {}


async def check_datastreams(connection, values):
    """Checks on the Datastreams: existence, one configuration each, samplingFrequency, forceQuality."""
    properties = await datastream_properties(
        connection, values["datastreamId"], "datastreamId"
    )
    if values["referenceDatastreamId"] is not None:
        await datastream_properties(
            connection,
            values["referenceDatastreamId"],
            "referenceDatastreamId",
        )
    if await connection.fetchval(
        f"SELECT EXISTS (SELECT 1 FROM {TABLE} WHERE datastream_id=$1);",
        values["datastreamId"],
    ):
        raise Conflict(
            f"Datastream {values['datastreamId']} already has an aggregation configuration."
        )
    if (
        values["mode"] == "sampled"
        and parse_sampling_frequency(properties.get("samplingFrequency"))
        is None
    ):
        raise BadRequest(
            "mode='sampled' needs a samplingFrequency in the Datastream properties, "
            "as a fixed ISO 8601 duration (e.g. 'PT10M')."
        )
    if values["forceQuality"] is not None:
        checks = constraint_count(properties)
        if checks > MAX_CONSTRAINTS:
            raise BadRequest(
                f"The Datastream has {checks} constraints; at most {MAX_CONSTRAINTS} are supported."
            )
        if values["forceQuality"] >> (2 * (checks + 2)):
            raise BadRequest(
                f"'forceQuality' does not fit the quality mask of this Datastream "
                f"({checks} constraints: at most {4 ** (checks + 2) - 1})."
            )


async def fetch_configuration(connection, aggregation_id, *, for_update=False):
    """One configuration row; 404 if missing."""
    row = await connection.fetchrow(
        f"SELECT * FROM {TABLE} WHERE id=$1"
        + (" FOR UPDATE" if for_update else ""),
        aggregation_id,
    )
    if row is None:
        raise NotFound("Aggregation configuration not found.")
    return row


def base_url():
    """Public root of the API, for the links."""
    return f"{HOSTNAME.rstrip('/')}{SUBPATH}{VERSION}"


def serialize_configuration(row):
    """A configuration row as returned by the API."""
    values = {key: row[column] for key, column in COLUMNS.items()}
    for key in ("startTime", "endTime"):
        if values[key] is not None:
            values[key] = values[key].isoformat()
    values["missingValues"] = list(values["missingValues"])
    root = base_url()
    document = {
        "id": row["id"],
        **values,
        "initialized": row["initialized"],
        "@iot.selfLink": f"{root}/Aggregations({row['id']})",
        "Datastream@iot.navigationLink": f"{root}/Datastreams({row['datastream_id']})",
        "Aggregates@iot.navigationLink": f"{root}/Datastreams({row['datastream_id']})/Aggregates",
    }
    if row["reference_datastream_id"] is not None:
        document["ReferenceDatastream@iot.navigationLink"] = (
            f"{root}/Datastreams({row['reference_datastream_id']})"
        )
    return jsonable_encoder(document)
