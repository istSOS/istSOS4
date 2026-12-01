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

"""DELETE /Aggregations(id): delete a configuration (administrators).

Only the configuration is deleted: the results already calculated stay in the
aggregation tables. A configuration created again for the same Datastream
starts from scratch and overwrites them.
"""

from app.v1.endpoints.aggregation_functions import (
    MAX_ID,
    TABLE,
    ensure_configuration_available,
    pool_dependency,
    require_administrator,
    user,
)
from app.v1.endpoints.exceptions import NotFound
from fastapi import APIRouter, Path
from fastapi.responses import Response

v1 = APIRouter(tags=["Aggregations"])


@v1.delete(
    "/Aggregations({aggregation_id})",
    status_code=204,
    summary="Delete an aggregation configuration",
    description="Deletes only the configuration: the calculated results are kept.",
)
async def delete_aggregation_configuration(
    aggregation_id: int = Path(ge=1, le=MAX_ID),
    current_user=user,
    pool=pool_dependency,
):
    """Delete one configuration; 404 if it does not exist."""
    require_administrator(current_user)
    async with pool.acquire() as connection, connection.transaction():
        await ensure_configuration_available(connection)
        deleted = await connection.fetchval(
            f"DELETE FROM {TABLE} WHERE id=$1 RETURNING id;",
            aggregation_id,
        )
        if deleted is None:
            raise NotFound("Aggregation configuration not found.")
    return Response(status_code=204)
