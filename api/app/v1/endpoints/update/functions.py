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

from app import AUTHORIZATION, NETWORK, STAPLUS, VERSIONING
from app.utils.utils import (
    check_iot_id_in_payload,
    handle_associations,
    handle_datetime_fields,
    handle_result_field,
    validate_epsg,
)
from app.v1.endpoints.exceptions import BadRequest, Forbidden
from app.v1.endpoints.functions import get_observation_type, insert_commit


def phenomenon_time_filter(phenomenon_time, index):
    if phenomenon_time is None:
        return ""
    return f' AND "phenomenonTimeStart" = ${index}'


async def check_id_exists(
    connection, entity_name, entity_id, phenomenon_time=None
):
    query = f"""
        SELECT id
        FROM sensorthings."{entity_name}"
        WHERE id = $1{phenomenon_time_filter(phenomenon_time, 2)}
    """
    args = (
        [entity_id]
        if phenomenon_time is None
        else [entity_id, phenomenon_time]
    )
    return await connection.fetchval(query, *args)


async def set_commit(connection, commit_message, current_user):
    if not (VERSIONING or AUTHORIZATION):
        return None

    if current_user and current_user["role"] == "qc":
        if commit_message:
            await connection.execute("RESET ROLE;")
            raise Forbidden("QC user cannot provide commit message")

        return await connection.fetchval(
            """
                SELECT id FROM sensorthings."Commit"
                WHERE user_id = $1::bigint
            """,
            current_user["id"],
        )

    if not commit_message:
        await connection.execute("RESET ROLE;")
        raise BadRequest("No commit message provided")

    commit = {
        "message": commit_message,
        "author": current_user["uri"] if current_user else "anonymous",
        "encodingType": "text/plain",
    }

    if current_user:
        commit["user_id"] = current_user["id"]

    return await insert_commit(connection, commit, "UPDATE")


async def update_entity(
    connection,
    entity_name,
    entity_id,
    payload,
    obs=False,
    phenomenon_time=None,
):
    payload = {
        key: json.dumps(value) if isinstance(value, dict) else value
        for key, value in payload.items()
    }
    set_clause = ", ".join(
        [
            (
                f'"{key}" = ${i + 1}'
                if key != "location" and key != "feature"
                else f'"{key}" = ST_GeomFromGeoJSON(${i + 1})'
            )
            for i, key in enumerate(payload.keys())
        ]
    )
    if obs:
        args = list(payload.values())
        if phenomenon_time is not None:
            args.append(phenomenon_time)
        updated = await connection.fetchrow(
            f"""
                UPDATE sensorthings."{entity_name}"
                SET {set_clause}
                WHERE id = {entity_id}{phenomenon_time_filter(phenomenon_time, len(payload) + 1)}
                RETURNING "phenomenonTimeStart", "phenomenonTimeEnd", "resultTime", "datastream_id";
            """,
            *args,
        )
    else:
        updated = await connection.fetchval(
            f"""
                UPDATE sensorthings."{entity_name}"
                SET {set_clause}
                WHERE id = {entity_id}
                RETURNING id;
            """,
            *payload.values(),
        )
    if updated is None:
        raise Forbidden("Insufficient privileges.")
    return updated


async def update_location_entity(
    connection,
    location_id,
    payload,
):
    if payload.get("location"):
        validate_epsg(payload["location"])

    if "Things" in payload:
        if isinstance(payload["Things"], dict):
            payload["Things"] = [payload["Things"]]
        for thing in payload["Things"]:
            if not isinstance(thing, dict) or list(thing.keys()) != [
                "@iot.id"
            ]:
                raise ValueError(
                    "Invalid format: Each thing should be a dictionary with a single key '@iot.id'."
                )
            thing_id = thing["@iot.id"]
            check = await connection.fetchval(
                """
                    UPDATE sensorthings."Thing_Location"
                    SET thing_id = $1
                    WHERE location_id = $2;
                """,
                thing_id,
                location_id,
            )
            if check is None:
                await connection.execute(
                    """
                        INSERT INTO sensorthings."Thing_Location" ("thing_id", "location_id")
                        VALUES ($1, $2)
                        ON CONFLICT ("thing_id", "location_id") DO NOTHING;
                    """,
                    thing_id,
                    location_id,
                )
            if payload.get("commit_id"):
                historical_location_id = await connection.fetchval(
                    """
                        INSERT INTO sensorthings."HistoricalLocation" ("thing_id", "commit_id")
                        VALUES ($1, $2)
                        RETURNING id;
                    """,
                    thing_id,
                    payload.get("commit_id"),
                )
            else:
                historical_location_id = await connection.fetchval(
                    """
                        INSERT INTO sensorthings."HistoricalLocation" ("thing_id")
                        VALUES ($1)
                        RETURNING id;
                """,
                    thing_id,
                )
            await connection.execute(
                """
                    INSERT INTO sensorthings."Location_HistoricalLocation" ("location_id", "historicallocation_id")
                    VALUES ($1, $2)
                    ON CONFLICT ("location_id", "historicallocation_id") DO NOTHING;
                """,
                location_id,
                historical_location_id,
            )
        payload.pop("Things")

    payload["gen_foi_id"] = None

    if payload:
        await update_entity(connection, "Location", location_id, payload)


async def update_thing_entity(connection, thing_id, payload):
    if STAPLUS:
        handle_associations(payload, ["Party"])

    if "Locations" in payload:
        if isinstance(payload["Locations"], dict):
            payload["Locations"] = [payload["Locations"]]
        for location in payload["Locations"]:
            if not isinstance(location, dict) or list(location.keys()) != [
                "@iot.id"
            ]:
                raise ValueError(
                    "Invalid format: Each location should be a dictionary with a single key '@iot.id'."
                )
            location_id = location["@iot.id"]
            check = await connection.fetchval(
                """
                    UPDATE sensorthings."Thing_Location"
                    SET location_id = $1
                    WHERE thing_id = $2;
                """,
                location_id,
                thing_id,
            )
            if check is None:
                await connection.execute(
                    """
                        INSERT INTO sensorthings."Thing_Location" ("thing_id", "location_id")
                        VALUES ($1, $2)
                        ON CONFLICT ("thing_id", "location_id") DO NOTHING;
                    """,
                    thing_id,
                    location_id,
                )
            if payload.get("commit_id"):
                historical_location_id = await connection.fetchval(
                    """
                        INSERT INTO sensorthings."HistoricalLocation" ("thing_id", "commit_id")
                        VALUES ($1, $2)
                        RETURNING id;
                    """,
                    thing_id,
                    payload.get("commit_id"),
                )
            else:
                historical_location_id = await connection.fetchval(
                    """
                        INSERT INTO sensorthings."HistoricalLocation" ("thing_id")
                        VALUES ($1)
                        RETURNING id;
                    """,
                    thing_id,
                )
            await connection.execute(
                """
                    INSERT INTO sensorthings."Location_HistoricalLocation" ("location_id", "historicallocation_id")
                    VALUES ($1, $2)
                    ON CONFLICT ("location_id", "historicallocation_id") DO NOTHING;
                """,
                location_id,
                historical_location_id,
            )
        payload.pop("Locations")

    await handle_nested_entities(
        connection,
        payload,
        thing_id,
        "Datastreams",
        "thing_id",
        "Datastream",
    )

    if payload:
        await update_entity(connection, "Thing", thing_id, payload)


async def update_historical_location_entity(
    connection, historical_location_id, payload
):
    if "Locations" in payload:
        if isinstance(payload["Locations"], dict):
            payload["Locations"] = [payload["Locations"]]
        for location in payload["Locations"]:
            if not isinstance(location, dict) or list(location.keys()) != [
                "@iot.id"
            ]:
                raise ValueError(
                    "Invalid format: Each location should be a dictionary with a single key '@iot.id'."
                )
            location_id = location["@iot.id"]
            check = await connection.fetchval(
                """
                    UPDATE sensorthings."Location_HistoricalLocation"
                    SET location_id = $1
                    WHERE historicallocation_id = $2;
                """,
                location_id,
                historical_location_id,
            )
            if check is None:
                await connection.execute(
                    """
                        INSERT INTO sensorthings."Location_HistoricalLocation" ("historicallocation_id", "location_id")
                        VALUES ($1, $2)
                        ON CONFLICT ("historicallocation_id", "location_id") DO NOTHING;
                    """,
                    historical_location_id,
                    location_id,
                )
        payload.pop("Locations")

    handle_datetime_fields(payload)

    handle_associations(payload, ["Thing"])

    if payload:
        await update_entity(
            connection,
            "HistoricalLocation",
            historical_location_id,
            payload,
        )


async def update_sensor_entity(connection, sensor_id, payload):
    await handle_nested_entities(
        connection,
        payload,
        sensor_id,
        "Datastreams",
        "sensor_id",
        "Datastream",
    )

    if payload:
        await update_entity(connection, "Sensor", sensor_id, payload)


async def update_observed_property_entity(
    connection, observed_property_id, payload
):
    await handle_nested_entities(
        connection,
        payload,
        observed_property_id,
        "Datastreams",
        "observedproperty_id",
        "Datastream",
    )

    if payload:
        await update_entity(
            connection, "ObservedProperty", observed_property_id, payload
        )


async def update_datastream_entity(connection, datastream_id, payload):
    handle_datetime_fields(payload, datastream=True)

    handle_associations(
        payload,
        (
            ["Thing", "Sensor", "ObservedProperty", "Network"]
            if NETWORK
            else ["Thing", "Sensor", "ObservedProperty"]
        ),
    )

    if STAPLUS:
        handle_associations(payload, ["Party", "License"])
        await handle_many_to_many_entities(
            connection,
            payload,
            datastream_id,
            "Campaigns",
            "Campaign_Datastream",
            "datastream_id",
            "campaign_id",
            "Campaign",
        )

    await handle_nested_entities(
        connection,
        payload,
        datastream_id,
        "Observations",
        "datastream_id",
        "Observation",
    )

    if payload:
        await update_entity(connection, "Datastream", datastream_id, payload)


async def update_feature_of_interest_entity(
    connection, feature_of_interest_id, payload
):
    if payload.get("feature"):
        validate_epsg(payload["feature"])

    await handle_nested_entities(
        connection,
        payload,
        feature_of_interest_id,
        "Observations",
        "featuresofinterest_id",
        "Observation",
    )

    if payload:
        await update_entity(
            connection, "FeaturesOfInterest", feature_of_interest_id, payload
        )


async def get_observation_datastream_type(
    connection, observation_id, phenomenon_time=None
):
    """Return the Observation's Datastream observationType, or None if the
    Observation does not exist. One lookup serves as existence check too."""
    row = await connection.fetchrow(
        f"""
            SELECT d."observationType"
            FROM sensorthings."Observation" o
            JOIN sensorthings."Datastream" d ON d.id = o.datastream_id
            WHERE o.id = $1{phenomenon_time_filter(phenomenon_time, 2)}
        """,
        observation_id,
        *([] if phenomenon_time is None else [phenomenon_time]),
    )
    return None if row is None else (row["observationType"],)


async def update_observation_entity(
    connection,
    observation_id,
    payload,
    phenomenon_time=None,
    observation_type=None,
):
    handle_datetime_fields(payload)

    handle_associations(payload, ["Datastream", "FeatureOfInterest"])

    if "result" in payload:
        if "datastream_id" in payload:
            observation_type = await get_observation_type(
                connection, payload["datastream_id"]
            )
        elif observation_type is None:
            found = await get_observation_datastream_type(
                connection, observation_id, phenomenon_time
            )
            observation_type = found and found[0]
        handle_result_field(payload, observation_type)

    if payload:
        return await update_entity(
            connection,
            "Observation",
            observation_id,
            payload,
            True,
            phenomenon_time,
        )


async def update_network_entity(connection, network_id, payload):
    await handle_nested_entities(
        connection,
        payload,
        network_id,
        "Datastreams",
        "network_id",
        "Datastream",
    )

    if payload:
        await update_entity(connection, "Network", network_id, payload)


async def update_party_entity(connection, party_id, payload):
    await handle_nested_entities(
        connection, payload, party_id, "Datastreams", "party_id", "Datastream"
    )
    await handle_nested_entities(
        connection, payload, party_id, "Things", "party_id", "Thing"
    )
    await handle_nested_entities(
        connection, payload, party_id, "Campaigns", "party_id", "Campaign"
    )
    await handle_nested_entities(
        connection,
        payload,
        party_id,
        "ObservationGroups",
        "party_id",
        "ObservationGroup",
    )

    if payload:
        await update_entity(connection, "Party", party_id, payload)


async def update_license_entity(connection, license_id, payload):
    await handle_nested_entities(
        connection,
        payload,
        license_id,
        "Datastreams",
        "license_id",
        "Datastream",
    )
    await handle_nested_entities(
        connection, payload, license_id, "Campaigns", "license_id", "Campaign"
    )
    await handle_nested_entities(
        connection,
        payload,
        license_id,
        "ObservationGroups",
        "license_id",
        "ObservationGroup",
    )

    if payload:
        await update_entity(connection, "License", license_id, payload)


async def update_campaign_entity(connection, campaign_id, payload):
    handle_datetime_fields(payload)
    handle_associations(payload, ["Party", "License"])

    await handle_many_to_many_entities(
        connection,
        payload,
        campaign_id,
        "Datastreams",
        "Campaign_Datastream",
        "campaign_id",
        "datastream_id",
        "Datastream",
    )
    await handle_many_to_many_entities(
        connection,
        payload,
        campaign_id,
        "ObservationGroups",
        "Campaign_ObservationGroup",
        "campaign_id",
        "observationgroup_id",
        "ObservationGroup",
    )

    if payload:
        await update_entity(connection, "Campaign", campaign_id, payload)


async def update_observation_group_entity(
    connection, observation_group_id, payload
):
    handle_datetime_fields(payload)
    handle_associations(payload, ["Party", "License"])

    await handle_many_to_many_entities(
        connection,
        payload,
        observation_group_id,
        "Campaigns",
        "Campaign_ObservationGroup",
        "observationgroup_id",
        "campaign_id",
        "Campaign",
    )

    await handle_observation_group_observations(
        connection, payload, observation_group_id
    )
    await handle_many_to_many_entities(
        connection,
        payload,
        observation_group_id,
        "Relations",
        "Relation_ObservationGroup",
        "observationgroup_id",
        "relation_id",
        "Relation",
    )

    if payload:
        await update_entity(
            connection, "ObservationGroup", observation_group_id, payload
        )


async def update_relation_entity(connection, relation_id, payload):
    has_object_input = "Object" in payload
    has_external_input = "externalResource" in payload
    if has_object_input and has_external_input:
        raise Exception(
            "Relation accepts only one of Object or externalResource."
        )

    handle_associations(payload, ["Subject", "Object"])
    await handle_many_to_many_entities(
        connection,
        payload,
        relation_id,
        "ObservationGroups",
        "Relation_ObservationGroup",
        "relation_id",
        "observationgroup_id",
        "ObservationGroup",
    )

    has_object = payload.get("object_id") is not None
    has_external = payload.get("externalResource") is not None
    if has_object:
        payload["externalResource"] = None
    elif has_external:
        payload["object_id"] = None

    if payload:
        await update_entity(connection, "Relation", relation_id, payload)


async def handle_observation_group_observations(
    connection, payload, observation_group_id
):
    async with connection.transaction():
        if "Observations" in payload:
            if isinstance(payload["Observations"], dict):
                payload["Observations"] = [payload["Observations"]]
            for observation in payload["Observations"]:
                if not isinstance(observation, dict) or list(
                    observation.keys()
                ) != ["@iot.id"]:
                    raise Exception(
                        "Invalid format: Each item in 'Observations' should be a dictionary with a single key '@iot.id'."
                    )
                await connection.execute(
                    """
                        INSERT INTO sensorthings."ObservationGroup_Observation"
                        ("observationgroup_id", "observation_id")
                        VALUES ($1, $2)
                        ON CONFLICT ("observationgroup_id", "observation_id") DO NOTHING;
                    """,
                    observation_group_id,
                    observation["@iot.id"],
                )
            payload.pop("Observations")


async def handle_nested_entities(
    connection, payload, entity_id, key, field, update_table
):
    async with connection.transaction():
        if key in payload:
            if isinstance(payload[key], dict):
                payload[key] = [payload[key]]
            for item in payload[key]:
                if not isinstance(item, dict) or list(item.keys()) != [
                    "@iot.id"
                ]:
                    raise ValueError(
                        f"Invalid format: Each item in '{key}' should be a dictionary with a single key '@iot.id'."
                    )
                related_id = item["@iot.id"]

                # Check the type here first and return a Bad Request here
                if not isinstance(related_id, int) or isinstance(
                    related_id, bool
                ):
                    raise ValueError(
                        f"'@iot.id' must be an integer, got {type(related_id).__name__}"
                    )

                # Parameterized Query
                await connection.execute(
                    f'UPDATE sensorthings."{update_table}" SET "{field}" = $1 WHERE id = $2;',
                    entity_id,
                    related_id,
                )
            payload.pop(key)


async def handle_many_to_many_entities(
    connection,
    payload,
    entity_id,
    key,
    table,
    source_column,
    target_column,
    target_entity,
):
    async with connection.transaction():
        if key in payload:
            if isinstance(payload[key], dict):
                payload[key] = [payload[key]]
            for item in payload[key]:
                if not isinstance(item, dict) or list(item.keys()) != [
                    "@iot.id"
                ]:
                    raise Exception(
                        f"Invalid format: Each item in '{key}' should be a dictionary with a single key '@iot.id'."
                    )
                check_iot_id_in_payload(item, target_entity)
                await connection.execute(
                    f"""
                        INSERT INTO sensorthings."{table}"
                        ("{source_column}", "{target_column}")
                        VALUES ($1, $2)
                        ON CONFLICT ("{source_column}", "{target_column}") DO NOTHING;
                    """,
                    entity_id,
                    item["@iot.id"],
                )
            payload.pop(key)
