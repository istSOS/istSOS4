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

"""POST /Aggregations: create the aggregation configuration of a Datastream (administrators)."""

from typing import Annotated

from app.utils.utils import require_json_content_type
from app.v1.endpoints.aggregation_functions import (
    COLUMNS,
    TABLE,
    check_datastreams,
    ensure_configuration_available,
    pool_dependency,
    require_administrator,
    serialize_configuration,
    user,
    validate_create_payload,
)
from fastapi import APIRouter, Body, Request
from fastapi.responses import JSONResponse

v1 = APIRouter(tags=["Aggregations"])

SAMPLED_EXAMPLE = {
    "datastreamId": 7,
    "minInputQuality": 2,
    "minCoverage": 0.8,
    "bucketTimezone": "Europe/Zurich",
}
EVENT_EXAMPLE = {
    "datastreamId": 17,
    "mode": "event",
    "referenceDatastreamId": 7,
    "minInputQuality": 2,
}


@v1.post(
    "/Aggregations",
    status_code=201,
    summary="Create an aggregation configuration",
    description=(
        "Required: datastreamId, minInputQuality (0-3). mode='sampled' (default) needs a "
        "samplingFrequency in the Datastream properties; mode='event' needs "
        "referenceDatastreamId. Configurations cannot be edited (only 'enabled'): "
        "delete and create again to change one. Optional bucketTimezone accepts an "
        "IANA timezone and takes precedence over utcOffsetMinutes."
    ),
)
async def create_aggregation_configuration(
    request: Request,
    payload: Annotated[dict, Body(examples=[SAMPLED_EXAMPLE, EVENT_EXAMPLE])],
    current_user=user,
    pool=pool_dependency,
):
    """Validate, check the Datastreams and insert the configuration."""
    require_administrator(current_user)
    require_json_content_type(request)
    values = validate_create_payload(payload)
    async with pool.acquire() as connection, connection.transaction():
        await ensure_configuration_available(connection)
        await check_datastreams(connection, values)
        columns = ", ".join(COLUMNS.values())
        placeholders = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
        row = await connection.fetchrow(
            f"INSERT INTO {TABLE} ({columns}) VALUES ({placeholders}) RETURNING *;",
            *(values[key] for key in COLUMNS),
        )
    result = serialize_configuration(row)
    return JSONResponse(
        status_code=201,
        content=result,
        headers={"Location": result["@iot.selfLink"]},
    )
