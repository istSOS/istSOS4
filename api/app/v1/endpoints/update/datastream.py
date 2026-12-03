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

from app import (
    AUTHORIZATION,
    NETWORK,
    POSTGRES_PORT_WRITE,
    STAPLUS,
    VERSIONING,
)
from app.db.asyncpg_db import get_pool, get_pool_w
from app.utils.utils import validate_payload_keys
from app.v1.endpoints.error_response import error_response
from app.v1.endpoints.exceptions import BadRequest
from app.v1.endpoints.functions import set_role
from fastapi import APIRouter, Depends, Header, Request, status
from fastapi.responses import Response

from .functions import check_id_exists, set_commit, update_datastream_entity
from .put import build_put_payload, parse_body, request_body_openapi_example

v1 = APIRouter()

user = Header(default=None, include_in_schema=False)
message = Header(default=None, alias="commit-message", include_in_schema=False)

if AUTHORIZATION:
    from app.oauth import get_current_user

    user = Depends(get_current_user)

if VERSIONING or AUTHORIZATION:
    message = Header(alias="commit-message")

PAYLOAD_EXAMPLE = {
    "unitOfMeasurement": {
        "name": "Lumen",
        "symbol": "lm",
        "definition": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html/Lumen",
    },
    "description": "datastream 1",
    "name": "datastream name 1",
    "observationType": "http://www.opengis.net/def/observationType/OGC-OM/2.0/OM_Measurement",
}

ALLOWED_KEYS = [
    "name",
    "description",
    "unitOfMeasurement",
    "observationType",
    "observedArea",
    "phenomenonTime",
    "resultTime",
    "properties",
    "Thing",
    "Sensor",
    "ObservedProperty",
    "Observations",
]

if NETWORK:
    ALLOWED_KEYS.append("Network")

if STAPLUS:
    ALLOWED_KEYS.extend(["Party", "License", "Campaigns"])


@v1.api_route(
    "/Datastreams({datastream_id})",
    methods=["PATCH"],
    tags=["Datastreams"],
    summary="Update a Datastream",
    description="Update a Datastream",
    status_code=status.HTTP_200_OK,
    openapi_extra=request_body_openapi_example(PAYLOAD_EXAMPLE),
)
async def update_datastream(
    datastream_id: int,
    payload=Depends(parse_body),
    commit_message=message,
    current_user=user,
    pool=Depends(get_pool_w) if POSTGRES_PORT_WRITE else Depends(get_pool),
):
    if not datastream_id:
        raise BadRequest("Datastream ID not provided")

    async with pool.acquire() as connection:
        async with connection.transaction():
            if current_user is not None:
                await set_role(connection, current_user)

            if not await check_id_exists(
                connection, "Datastream", datastream_id
            ):
                if current_user is not None:
                    await connection.execute("RESET ROLE;")

                return error_response(
                    status.HTTP_404_NOT_FOUND, "Datastream not found."
                )

            if not payload:
                if current_user is not None:
                    await connection.execute("RESET ROLE;")
                return Response(status_code=status.HTTP_200_OK)

            validate_payload_keys(payload, ALLOWED_KEYS)

            commit_id = await set_commit(
                connection,
                commit_message,
                current_user,
            )
            if commit_id is not None:
                payload["commit_id"] = commit_id

            await update_datastream_entity(
                connection,
                datastream_id,
                payload,
            )

            if current_user is not None:
                await connection.execute("RESET ROLE;")

    return Response(status_code=status.HTTP_200_OK)


REQUIRED_PUT_KEYS = [
    "name",
    "description",
    "unitOfMeasurement",
    "observationType",
]
OPTIONAL_PUT_KEYS = [
    "observedArea",
    "phenomenonTime",
    "resultTime",
    "properties",
]


@v1.api_route(
    "/Datastreams({datastream_id})",
    methods=["PUT"],
    tags=["Datastreams"],
    summary="Replace a Datastream",
    description="Replace a Datastream (full update)",
    status_code=status.HTTP_200_OK,
    openapi_extra=request_body_openapi_example(PAYLOAD_EXAMPLE),
)
async def replace_datastream(
    datastream_id: int,
    request: Request,
    commit_message=message,
    current_user=user,
    pool=Depends(get_pool_w) if POSTGRES_PORT_WRITE else Depends(get_pool),
):
    payload = build_put_payload(
        await parse_body(request), REQUIRED_PUT_KEYS, OPTIONAL_PUT_KEYS
    )
    return await update_datastream(
        datastream_id,
        payload,
        commit_message=commit_message,
        current_user=current_user,
        pool=pool,
    )
