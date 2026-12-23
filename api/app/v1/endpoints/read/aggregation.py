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

"""GET /Aggregations and /Aggregations(id): read the aggregation configurations (administrators)."""

from urllib.parse import urlencode

from app.utils.utils import pagination_origin
from app.v1.endpoints.aggregation_functions import (
    MAX_ID,
    TABLE,
    ensure_configuration_available,
    fetch_configuration,
    pool_dependency,
    require_administrator,
    serialize_configuration,
    user,
)
from fastapi import APIRouter, Path, Query, Request
from fastapi.responses import JSONResponse

v1 = APIRouter(tags=["Aggregations"])


@v1.get("/Aggregations", summary="List aggregation configurations")
async def list_aggregation_configurations(
    request: Request,
    datastream_id: int | None = Query(
        default=None, alias="datastreamId", ge=1, le=MAX_ID
    ),
    enabled: bool | None = Query(default=None),
    top: int = Query(default=100, alias="$top", ge=1, le=1000),
    skip: int = Query(default=0, alias="$skip", ge=0, le=MAX_ID),
    current_user=user,
    pool=pool_dependency,
):
    """Configurations ordered by id, optionally filtered by Datastream and enabled."""
    require_administrator(current_user)
    async with pool.acquire() as connection:
        await ensure_configuration_available(connection)
        rows = await connection.fetch(
            f"SELECT * FROM {TABLE} WHERE ($1::bigint IS NULL OR datastream_id=$1) "
            "AND ($2::boolean IS NULL OR enabled=$2) ORDER BY id LIMIT $3 OFFSET $4;",
            datastream_id,
            enabled,
            top + 1,
            skip,
        )
    response = {"value": [serialize_configuration(row) for row in rows[:top]]}
    if len(rows) > top:
        parameters = {"$top": top, "$skip": skip + top}
        if datastream_id is not None:
            parameters["datastreamId"] = datastream_id
        if enabled is not None:
            parameters["enabled"] = str(enabled).lower()
        origin = pagination_origin(request).rstrip("/")
        response["@iot.nextLink"] = (
            f"{origin}{request.url.path}?{urlencode(parameters)}"
        )
    return JSONResponse(content=response)


@v1.get(
    "/Aggregations({aggregation_id})",
    summary="Get an aggregation configuration",
)
async def get_aggregation_configuration(
    aggregation_id: int = Path(ge=1, le=MAX_ID),
    current_user=user,
    pool=pool_dependency,
):
    """One configuration; 404 if it does not exist."""
    require_administrator(current_user)
    async with pool.acquire() as connection:
        await ensure_configuration_available(connection)
        row = await fetch_configuration(connection, aggregation_id)
    return JSONResponse(content=serialize_configuration(row))
