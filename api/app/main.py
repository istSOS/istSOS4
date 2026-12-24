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

import asyncio
import logging
import time
from contextlib import asynccontextmanager

import asyncpg
from app import HOSTNAME, POSTGRES_PORT_WRITE, REDIS, SUBPATH, VERSION
from app.db.asyncpg_db import get_pool, get_pool_w
from app.db.redis_db import clear_query_cache
from app.settings import serverSettings, tables
from app.v1 import api
from fastapi import FastAPI
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

logger = logging.getLogger(__name__)

# How long the API waits for Redis when it starts.
REDIS_STARTUP_SECONDS = 30


async def initialize_pool():
    retries = 0
    max_retries = 30

    while True:
        try:
            await get_pool()
            if POSTGRES_PORT_WRITE:
                await get_pool_w()
            break
        except (
            asyncpg.PostgresConnectionError,
            asyncpg.TooManyConnectionsError,
        ) as error:
            retries += 1
            logger.warning(
                "Database pool initialization failed (attempt %s/%s): %s",
                retries,
                max_retries,
                error,
            )
            if retries >= max_retries:
                raise
            await asyncio.sleep(1)
        except ValueError:
            logger.exception("Invalid database configuration during startup")
            raise


async def initialize_query_cache():
    """
    Start with an empty query cache.

    The compiled SQL contains settings such as TOP_VALUE and HOSTNAME, and
    Redis keeps it across restarts, so queries compiled by a previous run may
    not match the current configuration or code. For the same reason the API
    does not start if Redis stays unreachable.
    """
    deadline = time.monotonic() + REDIS_STARTUP_SECONDS

    while True:
        try:
            await asyncio.to_thread(clear_query_cache)
            break
        except (RedisConnectionError, RedisTimeoutError) as error:
            if time.monotonic() >= deadline:
                logger.error(
                    "Redis is unreachable: start it, or set REDIS=0 to run "
                    "without it"
                )
                raise
            logger.warning("Waiting for Redis: %s", error)
            await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await initialize_pool()
    if REDIS:
        await initialize_query_cache()
    yield


app = FastAPI(
    title="OGC SensorThings API",
    description="A SensorThings API implementation in Python using FastAPI.",
    lifespan=lifespan,
    openapi_tags=[
        {
            "name": "Read root",
        }
    ],
)


def __handle_root():
    value = []
    for table in tables:
        value.append(
            {
                "name": table,
                "url": f"{HOSTNAME}{SUBPATH}{VERSION}/{table}",
            }
        )

    response = {
        "value": value,
        "serverSettings": serverSettings,
    }
    return response


@app.get(f"{SUBPATH}{VERSION}", tags=["Read root"])
async def read_root():
    return __handle_root()


app.mount(f"{SUBPATH}{VERSION}", api.v1)
