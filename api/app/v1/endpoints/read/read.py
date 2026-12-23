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

import json
import logging
import re
from datetime import datetime, timezone

import asyncpg
import ujson
from app import (
    ANONYMOUS_VIEWER,
    AUTHORIZATION,
    COUNT_ESTIMATE_THRESHOLD,
    COUNT_MODE,
    HOSTNAME,
    PARTITION_CHUNK,
    REDIS,
    SUBPATH,
    VERSION,
    VERSIONING,
)
from app.db.asyncpg_db import get_pool
from app.db.redis_db import QUERY_CACHE_PREFIX, redis
from app.oauth import get_current_user
from app.settings import serverSettings, tables
from app.sta2rest import sta2rest
from app.sta2rest.odata_query.exceptions import (
    InvalidCollectionException,
    InvalidFieldException,
)
from app.sta2rest.visitors import VIRTUAL_EXPANSION_MARKER
from app.utils.utils import build_nextLink, pagination_origin
from app.v1.endpoints.functions import set_role
from app.v1.endpoints.exceptions import BadRequest, NotFound, STAError
from app.virtual_datastreams.configuration import MAX_ID, datastream_properties, virtual
from app.virtual_datastreams.query import read_observations as read_virtual_observations
from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse, StreamingResponse

from .query_parameters import CommonQueryParams, get_common_query_params

v1 = APIRouter()
logger = logging.getLogger(__name__)
DATASTREAM_PATH = re.compile(r"(?:^|/)Datastreams?\(([0-9]{1,19})\)(?:/|$)")
OBSERVATIONS_PATH = re.compile(r"(?:^|/)Observations?(?:\(|/|$)")
EXPANSION_KEYS = set(sta2rest.STA2REST.ENTITY_MAPPING)


user = Header(default=None, include_in_schema=False)

if AUTHORIZATION and not ANONYMOUS_VIEWER:
    from app.oauth import get_current_user

    user = Depends(get_current_user)


def __handle_root():
    """
    Handle the root path.

    Args:
        request (Request): The incoming request object.

    Returns:
        dict: The response containing the value and server settings.
    """
    value = []
    # append the domain to the path for each table
    for table in tables:
        value.append(
            {
                "name": table,
                "url": f"{HOSTNAME}{SUBPATH}{VERSION}" + "/" + table,
            }
        )

    response = {
        "value": value,
        "serverSettings": serverSettings,
    }
    return response


async def wrapped_result_generator(first_item, result):
    try:
        yield first_item
        async for item in result:
            yield item
    finally:
        await result.aclose()


async def stream_or_error(result, media_type="application/json"):
    try:
        first_item = await anext(result)
        return StreamingResponse(
            wrapped_result_generator(first_item, result),
            media_type=media_type,
            status_code=status.HTTP_200_OK,
        )
    except StopAsyncIteration:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={
                "code": 404,
                "type": "error",
                "message": "Not Found",
            },
        )
    except STAError:
        raise
    except (
        asyncpg.PostgresConnectionError,
        asyncpg.TooManyConnectionsError,
    ):
        logger.exception("Database unavailable during initial stream fetch")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "code": 503,
                "type": "error",
                "message": "Database temporarily unavailable",
            },
        )
    except asyncpg.PostgresError:
        logger.exception("PostgreSQL error during initial stream fetch")
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "code": 500,
                "type": "error",
                "message": "Internal server error",
            },
        )
    except Exception:
        logger.exception("Unexpected error during initial stream fetch")
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "code": 500,
                "type": "error",
                "message": "Internal server error",
            },
        )


def unsupported_expansion(row):
    if isinstance(row, list):
        return any(unsupported_expansion(item) for item in row)
    if isinstance(row, dict):
        return row.get("Observations") == VIRTUAL_EXPANSION_MARKER or any(
            unsupported_expansion(value) for key, value in row.items() if key in EXPANSION_KEYS
        )
    return False


async def virtual_response(request, path, pool, current_user, origin):
    target = DATASTREAM_PATH.search(path)
    if target is None:
        return None
    remaining = path[target.end():]
    observation = OBSERVATIONS_PATH.match(remaining)
    options = request.query_params
    if not observation and not any(option in options for option in ("$as_of", "$from_to", "$expand")):
        return None
    stream_id = int(target[1])
    if stream_id > MAX_ID:
        return None
    async with pool.acquire() as connection:
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            if current_user is not None or ANONYMOUS_VIEWER:
                await set_role(connection, current_user or {"username": "guest"})
            try:
                properties = await datastream_properties(connection, stream_id)
            except NotFound:
                properties = None
            if not virtual(properties):
                if current_user is not None or ANONYMOUS_VIEWER:
                    await connection.execute("RESET ROLE")
                return None
            if "$as_of" in options or "$from_to" in options:
                raise BadRequest("Virtual Datastreams do not support historical queries.")
            if not observation:
                node = sta2rest.STA2REST.parse_query_options(request.url.query)
                if node.expand and any(
                    item.identifier.split("/", 1)[0] in {"Observation", "Observations"}
                    for item in node.expand.identifiers
                ):
                    raise BadRequest("Virtual Observation expansion is unsupported.")
                if current_user is not None or ANONYMOUS_VIEWER:
                    await connection.execute("RESET ROLE")
                return None
            if target.start() != 0 or remaining != "Observations":
                raise BadRequest("Use the Virtual Datastream's Observations collection directly.")
            full_path = request.url.path + (f"?{request.url.query}" if request.url.query else "")
            try:
                payload = await read_virtual_observations(
                    connection,
                    stream_id,
                    properties["virtual"],
                    full_path,
                    options,
                    origin=origin,
                )
            except asyncpg.DataError as exc:
                raise BadRequest("Virtual expression could not be evaluated for this query.") from exc
            if current_user is not None or ANONYMOUS_VIEWER:
                await connection.execute("RESET ROLE")
            return JSONResponse(content=payload)


@v1.api_route(
    "/{path_name:path}",
    methods=["GET"],
    tags=["Catch All"],
    summary="Catch all GET requests",
    description="Handles all GET requests to the API",
)
async def catch_all_get(
    request: Request,
    path_name: str,
    current_user=user,
    pool=Depends(get_pool),
    params: CommonQueryParams = Depends(get_common_query_params),
):

    if not path_name:
        return __handle_root()

    try:
        origin = pagination_origin(request)
        virtual_result = await virtual_response(
            request, path_name, pool, current_user, origin
        )
        if virtual_result is not None:
            return virtual_result
        full_path = request.url.path
        if request.url.query:
            full_path += "?" + request.url.query

        data = None

        if REDIS:
            result = redis.get(QUERY_CACHE_PREFIX + full_path)
            if result:
                data = json.loads(result)
                print("Cache hit")
            else:
                print("Cache miss")

        if not data:
            data = sta2rest.STA2REST.convert_query(full_path)

        main_entity = data.get("main_entity")
        main_query = data.get("main_query")
        top_value = data.get("top_value")
        is_count = data.get("is_count")
        count_queries = data.get("count_queries")
        as_of_value = data.get("as_of_value")
        from_to_value = data.get("from_to_value")
        single_result = data.get("single_result")
        value = data.get("value")

        result = asyncpg_stream_results(
            main_entity,
            main_query,
            pool,
            top_value,
            is_count,
            count_queries,
            as_of_value,
            from_to_value,
            single_result,
            full_path,
            current_user,
            value,
            origin=origin,
            virtual_expansion_guard=data.get("virtual_expansion_guard", False),
        )

        return await stream_or_error(
            result, "text/plain" if value else "application/json"
        )

    except (HTTPException, STAError):
        raise
    except (InvalidFieldException, InvalidCollectionException) as e:
        in_path = isinstance(
            e, InvalidCollectionException
        ) or e.field_name in path_name.split("/")
        code = 404 if in_path else 400
        return JSONResponse(
            status_code=code,
            content={
                "code": code,
                "type": "error",
                "message": str(e),
            },
        )
    except ValueError as e:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"code": 400, "type": "error", "message": str(e)},
        )
    except (
        asyncpg.PostgresConnectionError,
        asyncpg.TooManyConnectionsError,
    ):
        logger.exception("Database unavailable in catch_all_get")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "code": 503,
                "type": "error",
                "message": "Database temporarily unavailable",
            },
        )
    except Exception:
        logger.exception("Unexpected error in catch_all_get")
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "code": 500,
                "type": "error",
                "message": "Internal server error",
            },
        )


async def asyncpg_stream_results(
    entity,
    query,
    pgpool,
    top,
    is_count,
    count_queries,
    as_of_value,
    from_to_value,
    single_result,
    full_path,
    current_user,
    value=False,
    *,
    origin,
    virtual_expansion_guard=False,
):
    async with pgpool.acquire() as connection:
        async with connection.transaction():
            if current_user is not None:
                await set_role(connection, current_user)
            else:
                if ANONYMOUS_VIEWER:
                    current_user = {"username": "guest"}
                    await set_role(connection, current_user)

            if is_count:
                if COUNT_MODE == "LIMIT_ESTIMATE":
                    query_count = await connection.fetchval(count_queries[0])
                    if query_count == COUNT_ESTIMATE_THRESHOLD:
                        query_count = await connection.fetchval(
                            "SELECT sensorthings.count_estimate($1) AS estimated_count",
                            count_queries[1],
                        )
                elif COUNT_MODE == "ESTIMATE_LIMIT":
                    query_count = await connection.fetchval(
                        "SELECT sensorthings.count_estimate($1) AS estimated_count",
                        count_queries[0],
                    )
                    if query_count < COUNT_ESTIMATE_THRESHOLD:
                        query_count = await connection.fetchval(
                            count_queries[1]
                        )
                else:
                    query_count = await connection.fetchval(count_queries[0])

            iot_count = (
                '"@iot.count": ' + str(query_count) + ","
                if is_count and not single_result
                else ""
            )
            buffered = None
            if not value and virtual_expansion_guard:
                buffered = await connection.fetch(query)
                if any(unsupported_expansion(ujson.loads(record["json"])) for record in buffered[:top - 1]):
                    raise BadRequest("Virtual Observation expansion is unsupported.")
            else:
                await connection.execute(f"DECLARE my_cursor CURSOR FOR {query}")

            if value:
                while True:
                    partition = await connection.fetch(
                        f"FETCH {PARTITION_CHUNK} FROM my_cursor"
                    )
                    if not partition:
                        break
                    raw = partition[0]["json"]
                    yield "null" if raw is None else str(raw)
                await connection.execute("CLOSE my_cursor")
                if current_user is not None:
                    await connection.execute("RESET ROLE")
                return

            start_json = ""
            is_first_partition = True
            has_rows = False

            if VERSIONING:
                as_of_value = (
                    as_of_value
                    if as_of_value is not None
                    else datetime.now(timezone.utc)
                    .isoformat(timespec="seconds")
                    .replace("+00:00", "Z")
                )

            total_rows = 0

            while True:
                if buffered is None:
                    partition = await connection.fetch(f"FETCH {PARTITION_CHUNK} FROM my_cursor")
                else:
                    partition = buffered[total_rows:total_rows + PARTITION_CHUNK]
                if not partition:
                    break

                partition_len = len(partition)
                total_rows += partition_len
                has_rows = True

                if total_rows >= top:
                    partition = partition[:-1]
                    if not partition and not is_first_partition:
                        break

                if (
                    VERSIONING
                    and single_result
                    and partition_len == 1
                    and entity != "Commit"
                    and not from_to_value
                ):
                    partition_data = ujson.loads(partition[0]["json"])
                    if isinstance(partition_data, dict):
                        partition_data["@iot.as_of"] = as_of_value
                    partition_json = ujson.dumps(
                        partition_data,
                        escape_forward_slashes=False,
                    )
                else:
                    processed_partition = [
                        ujson.loads(record["json"]) for record in partition
                    ]
                    partition_json = ujson.dumps(
                        processed_partition,
                        escape_forward_slashes=False,
                    )[1:-1]

                if is_first_partition:
                    if partition_len > 0 and not single_result:
                        start_json = "{"

                    as_of = (
                        f'"@iot.as_of": "{as_of_value}",'
                        if VERSIONING
                        and entity != "Commit"
                        and not single_result
                        and not from_to_value
                        else ""
                    )
                    start_json += as_of + iot_count
                    start_json += (
                        '"value": ['
                        if (partition_len > 0 and not single_result)
                        else ""
                    )

                    yield start_json + partition_json
                    is_first_partition = False
                else:
                    yield "," + partition_json

            if not has_rows and not single_result:
                yield "{" + iot_count + '"value": []}'

            if has_rows and not single_result:
                next_link = (
                    build_nextLink(full_path, total_rows, origin=origin)
                    if total_rows >= top
                    else None
                )
                next_link_json = (
                    f',"@iot.nextLink": {json.dumps(next_link)}' if next_link else ""
                )
                yield "]" + next_link_json + "}"

            if buffered is None:
                await connection.execute("CLOSE my_cursor")

            if current_user is not None:
                await connection.execute("RESET ROLE")
