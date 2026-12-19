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

"""PATCH /Aggregations(id): enable or disable a configuration (administrators).

Only 'enabled' can change. Disabled, the Datastream is skipped by the service
and its results stay readable (e.g. a dismissed station). Enabled again, it
continues from the current watermark: changes made to its observations while
it was disabled are not picked up (delete and create the configuration again
to recalculate everything).
"""

from typing import Annotated

from app.utils.utils import require_json_content_type
from app.v1.endpoints.aggregation_functions import (
    MAX_ID,
    TABLE,
    ensure_configuration_available,
    fetch_configuration,
    pool_dependency,
    require_administrator,
    serialize_configuration,
    user,
    validate_patch_payload,
)
from fastapi import APIRouter, Body, Path, Request
from fastapi.responses import JSONResponse

v1 = APIRouter(tags=["Aggregations"])


@v1.patch(
    "/Aggregations({aggregation_id})",
    summary="Enable or disable an aggregation configuration",
    description=(
        "Only 'enabled' can be changed. Disabled: the service stops updating the "
        "Datastream, its results stay readable. Enabled again: it continues from the "
        "current watermark. To change anything else, delete and create again."
    ),
)
async def patch_aggregation_configuration(
    request: Request,
    aggregation_id: Annotated[int, Path(ge=1, le=MAX_ID)],
    payload: Annotated[dict, Body(examples=[{"enabled": False}])],
    current_user=user,
    pool=pool_dependency,
):
    """Set 'enabled' of one configuration."""
    require_administrator(current_user)
    require_json_content_type(request)
    enabled = validate_patch_payload(payload)
    async with pool.acquire() as connection, connection.transaction():
        await ensure_configuration_available(connection)
        await fetch_configuration(connection, aggregation_id, for_update=True)
        row = await connection.fetchrow(
            f"UPDATE {TABLE} SET enabled=$2, "
            "checkpoint=CASE WHEN NOT enabled AND $2 THEN "
            "(SELECT watermark FROM aggregation.service_state) "
            "ELSE checkpoint END WHERE id=$1 RETURNING *;",
            aggregation_id,
            enabled,
        )
    return JSONResponse(content=serialize_configuration(row))
