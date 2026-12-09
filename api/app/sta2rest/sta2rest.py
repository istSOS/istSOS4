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

"""
Module: STA2REST

Author: Filippo Finke

This module provides utility functions to convert various elements used in SensorThings queries to their corresponding
representations in a REST API.
"""

import re
from datetime import datetime, timezone

from app import AUTHORIZATION, DEBUG, NETWORK, STAPLUS, VERSION, VERSIONING
from app.utils.utils import insert_navigation_link
from dateutil.parser import isoparse

from .odata_query.exceptions import InvalidCollectionException
from .sta_parser.ast import *
from .sta_parser.lexer import Lexer
from .sta_parser.parser import Parser
from .visitors import NodeVisitor


class STA2REST:
    """
    This class provides utility functions to convert various elements used in SensorThings queries to their corresponding
    representations in a REST API.
    """

    # Mapping from SensorThings entities to their corresponding database table names
    ENTITY_MAPPING = {
        "Commits": "Commit",
        "Things": "Thing",
        "Locations": "Location",
        "Sensors": "Sensor",
        "ObservedProperties": "ObservedProperty",
        "Datastreams": "Datastream",
        "Observations": "Observation",
        "FeaturesOfInterest": "FeaturesOfInterest",
        "HistoricalLocations": "HistoricalLocation",
        "Commit": "Commit",
        "Thing": "Thing",
        "Location": "Location",
        "Sensor": "Sensor",
        "ObservedProperty": "ObservedProperty",
        "Datastream": "Datastream",
        "Observation": "Observation",
        "FeatureOfInterest": "FeaturesOfInterest",
        "HistoricalLocation": "HistoricalLocation",
    }

    COLLECTION_ENTITY_NAMES = {
        "Commits",
        "Things",
        "Locations",
        "Sensors",
        "ObservedProperties",
        "Datastreams",
        "Observations",
        "FeaturesOfInterest",
        "HistoricalLocations",
    }

    if NETWORK:
        ENTITY_MAPPING.update({"Networks": "Network", "Network": "Network"})
        COLLECTION_ENTITY_NAMES.add("Networks")

    SINGLE_ENTITY_NAMES = set(ENTITY_MAPPING) - COLLECTION_ENTITY_NAMES

    NAVIGATION_ALIASES = {}

    # Default columns for each entity
    DEFAULT_SELECT = {
        "Network": ["id", "self_link", "datastream_navigation_link", "name"],
        "NetworkTravelTime": [
            "id",
            "self_link",
            "datastream_navigation_link",
            "name",
            "system_time_validity",
        ],
        "Commit": [
            "id",
            "self_link",
            "location_navigation_link",
            "thing_navigation_link",
            "historicallocation_navigation_link",
            "observedproperty_navigation_link",
            "sensor_navigation_link",
            "datastream_navigation_link",
            "featuresofinterest_navigation_link",
            "observation_navigation_link",
            "author",
            "encoding_type",
            "message",
            "date",
            "action_type",
        ],
        "Location": [
            "id",
            "self_link",
            "thing_navigation_link",
            "historicallocation_navigation_link",
            "name",
            "description",
            "encoding_type",
            "location",
            "properties",
        ],
        "LocationTravelTime": [
            "id",
            "self_link",
            "thing_navigation_link",
            "historicallocation_navigation_link",
            "name",
            "description",
            "encoding_type",
            "location",
            "properties",
            "system_time_validity",
        ],
        "Thing": [
            "id",
            "self_link",
            "location_navigation_link",
            "historicallocation_navigation_link",
            "datastream_navigation_link",
            "name",
            "description",
            "properties",
        ],
        "ThingTravelTime": [
            "id",
            "self_link",
            "location_navigation_link",
            "historicallocation_navigation_link",
            "datastream_navigation_link",
            "name",
            "description",
            "properties",
            "system_time_validity",
        ],
        "HistoricalLocation": [
            "id",
            "self_link",
            "location_navigation_link",
            "thing_navigation_link",
            "time",
        ],
        "HistoricalLocationTravelTime": [
            "id",
            "self_link",
            "location_navigation_link",
            "thing_navigation_link",
            "time",
            "system_time_validity",
        ],
        "ObservedProperty": [
            "id",
            "self_link",
            "datastream_navigation_link",
            "name",
            "description",
            "definition",
            "properties",
        ],
        "ObservedPropertyTravelTime": [
            "id",
            "self_link",
            "datastream_navigation_link",
            "name",
            "description",
            "definition",
            "properties",
            "system_time_validity",
        ],
        "Sensor": [
            "id",
            "self_link",
            "datastream_navigation_link",
            "name",
            "description",
            "encoding_type",
            "sensor_metadata",
            "properties",
        ],
        "SensorTravelTime": [
            "id",
            "self_link",
            "datastream_navigation_link",
            "name",
            "description",
            "encoding_type",
            "sensor_metadata",
            "properties",
            "system_time_validity",
        ],
        "Datastream": [
            "id",
            "self_link",
            "thing_navigation_link",
            "sensor_navigation_link",
            "observedproperty_navigation_link",
            "observation_navigation_link",
            "name",
            "description",
            "unit_of_measurement",
            "observation_type",
            "observed_area",
            "phenomenon_time",
            "result_time",
            "properties",
        ],
        "DatastreamTravelTime": [
            "id",
            "self_link",
            "thing_navigation_link",
            "sensor_navigation_link",
            "observedproperty_navigation_link",
            "observation_navigation_link",
            "name",
            "description",
            "unit_of_measurement",
            "observation_type",
            "observed_area",
            "phenomenon_time",
            "result_time",
            "properties",
            "system_time_validity",
        ],
        "FeaturesOfInterest": [
            "id",
            "self_link",
            "observation_navigation_link",
            "name",
            "description",
            "encoding_type",
            "feature",
            "properties",
        ],
        "FeaturesOfInterestTravelTime": [
            "id",
            "self_link",
            "observation_navigation_link",
            "name",
            "description",
            "encoding_type",
            "feature",
            "properties",
            "system_time_validity",
        ],
        "Observation": [
            "id",
            "self_link",
            "featuresofinterest_navigation_link",
            "datastream_navigation_link",
            "phenomenon_time",
            "result_time",
            "result",
            "result_quality",
            "valid_time",
            "parameters",
        ],
        "ObservationDataArray": [
            "id",
            "phenomenon_time",
            "result_time",
            "result",
            "result_quality",
            "valid_time",
            "parameters",
        ],
        "ObservationTravelTime": [
            "id",
            "self_link",
            "featuresofinterest_navigation_link",
            "datastream_navigation_link",
            "phenomenon_time",
            "result_time",
            "result",
            "result_quality",
            "valid_time",
            "parameters",
            "system_time_validity",
        ],
    }

    SELECT_MAPPING = {
        "encodingType": "encoding_type",
        "metadata": "sensor_metadata",
        "unitOfMeasurement": "unit_of_measurement",
        "observationType": "observation_type",
        "observedArea": "observed_area",
        "phenomenonTime": "phenomenon_time",
        "resultTime": "result_time",
        "resultQuality": "result_quality",
        "validTime": "valid_time",
        "systemTimeValidity": "system_time_validity",
        "actionType": "action_type",
        "selfLink": "self_link",
    }

    if STAPLUS:
        ENTITY_MAPPING.update(
            {
                "Parties": "Party",
                "Licenses": "License",
                "Campaigns": "Campaign",
                "ObservationGroups": "ObservationGroup",
                "Relations": "Relation",
                "Party": "Party",
                "License": "License",
                "Campaign": "Campaign",
                "ObservationGroup": "ObservationGroup",
                "Relation": "Relation",
                "Subject": "Observation",
                "Object": "Observation",
                "Objects": "Relation",
                "Subjects": "Relation",
            }
        )

        COLLECTION_ENTITY_NAMES.update(
            {
                "Parties",
                "Licenses",
                "Campaigns",
                "ObservationGroups",
                "Relations",
                "Objects",
                "Subjects",
            }
        )

        SINGLE_ENTITY_NAMES.update(
            {
                "Party",
                "License",
                "Campaign",
                "ObservationGroup",
                "Relation",
                "Subject",
                "Object",
            }
        )

        NAVIGATION_ALIASES.update(
            {
                ("Relation", "Subject"): {
                    "target": "Observation",
                    "relationship": "subject",
                    "inverse_relationship": "objects",
                },
                ("Relation", "Object"): {
                    "target": "Observation",
                    "relationship": "object",
                    "inverse_relationship": "subjects",
                },
                ("Observation", "Objects"): {
                    "target": "Relation",
                    "relationship": "objects",
                    "inverse_relationship": "subject",
                },
                ("Observation", "Subjects"): {
                    "target": "Relation",
                    "relationship": "subjects",
                    "inverse_relationship": "object",
                },
            }
        )

        DEFAULT_SELECT.update(
            {
                "Party": [
                    "id",
                    "self_link",
                    "datastream_navigation_link",
                    "thing_navigation_link",
                    "campaign_navigation_link",
                    "observationgroup_navigation_link",
                    "role",
                    "description",
                    "display_name",
                    "auth_id",
                ],
                "License": [
                    "id",
                    "self_link",
                    "datastream_navigation_link",
                    "campaign_navigation_link",
                    "observationgroup_navigation_link",
                    "name",
                    "definition",
                    "description",
                    "logo",
                    "attribution_text",
                ],
                "Campaign": [
                    "id",
                    "self_link",
                    "party_navigation_link",
                    "license_navigation_link",
                    "datastream_navigation_link",
                    "observationgroup_navigation_link",
                    "name",
                    "description",
                    "classification",
                    "terms_of_use",
                    "privacy_policy",
                    "creation_time",
                    "start_time",
                    "end_time",
                    "url",
                ],
                "ObservationGroup": [
                    "id",
                    "self_link",
                    "campaign_navigation_link",
                    "party_navigation_link",
                    "license_navigation_link",
                    "observation_navigation_link",
                    "relation_navigation_link",
                    "name",
                    "description",
                    "purpose",
                    "creation_time",
                    "end_time",
                    "terms_of_use",
                    "privacy_policy",
                    "data_quality",
                    "properties",
                ],
                "Relation": [
                    "id",
                    "self_link",
                    "observationgroup_navigation_link",
                    "subject_navigation_link",
                    "object_navigation_link",
                    "role",
                    "description",
                    "properties",
                    "external_resource",
                ],
            }
        )

        if VERSIONING:
            for entity in (
                "Party",
                "License",
                "Campaign",
                "ObservationGroup",
                "Relation",
            ):
                DEFAULT_SELECT[f"{entity}TravelTime"] = DEFAULT_SELECT[
                    entity
                ] + ["system_time_validity"]

        SELECT_MAPPING.update(
            {
                "displayName": "display_name",
                "authId": "auth_id",
                "attributionText": "attribution_text",
                "termsOfUse": "terms_of_use",
                "privacyPolicy": "privacy_policy",
                "creationTime": "creation_time",
                "startTime": "start_time",
                "endTime": "end_time",
                "dataQuality": "data_quality",
                "externalResource": "external_resource",
            }
        )

    REVERSE_SELECT_MAPPING = {v: k for k, v in SELECT_MAPPING.items()}

    if VERSIONING or AUTHORIZATION:
        for key in DEFAULT_SELECT:
            if key not in {"Commit", "ObservationDataArray"}:
                insert_navigation_link(
                    DEFAULT_SELECT, key, "commit_navigation_link"
                )

        if STAPLUS:
            insert_navigation_link(
                DEFAULT_SELECT, "Commit", "party_navigation_link"
            )
            insert_navigation_link(
                DEFAULT_SELECT, "Commit", "license_navigation_link"
            )
            insert_navigation_link(
                DEFAULT_SELECT, "Commit", "campaign_navigation_link"
            )
            insert_navigation_link(
                DEFAULT_SELECT,
                "Commit",
                "observationgroup_navigation_link",
            )
            insert_navigation_link(
                DEFAULT_SELECT, "Commit", "relation_navigation_link"
            )

    if NETWORK:
        insert_navigation_link(
            DEFAULT_SELECT, "Datastream", "network_navigation_link"
        )

        if VERSIONING or AUTHORIZATION:
            insert_navigation_link(
                DEFAULT_SELECT, "Commit", "network_navigation_link"
            )

        if VERSIONING:
            insert_navigation_link(
                DEFAULT_SELECT,
                "DatastreamTravelTime",
                "network_navigation_link",
            )

    if STAPLUS:
        insert_navigation_link(
            DEFAULT_SELECT, "Datastream", "party_navigation_link"
        )
        insert_navigation_link(
            DEFAULT_SELECT, "Datastream", "license_navigation_link"
        )
        insert_navigation_link(
            DEFAULT_SELECT, "Datastream", "campaign_navigation_link"
        )
        insert_navigation_link(
            DEFAULT_SELECT, "Thing", "party_navigation_link"
        )
        insert_navigation_link(
            DEFAULT_SELECT, "Observation", "observationgroup_navigation_link"
        )
        insert_navigation_link(
            DEFAULT_SELECT, "Observation", "objects_navigation_link"
        )
        insert_navigation_link(
            DEFAULT_SELECT, "Observation", "subjects_navigation_link"
        )

        if VERSIONING:
            for entity, links in (
                (
                    "DatastreamTravelTime",
                    (
                        "party_navigation_link",
                        "license_navigation_link",
                        "campaign_navigation_link",
                    ),
                ),
                ("ThingTravelTime", ("party_navigation_link",)),
                (
                    "ObservationTravelTime",
                    (
                        "observationgroup_navigation_link",
                        "objects_navigation_link",
                        "subjects_navigation_link",
                    ),
                ),
            ):
                for link in links:
                    insert_navigation_link(DEFAULT_SELECT, entity, link)

    @staticmethod
    def clean_entity_name(entity: str) -> str:
        return entity.replace("TravelTime", "")

    @staticmethod
    def resolve_navigation(parent_entity: str, navigation_name: str) -> dict:
        parent_entity = STA2REST.clean_entity_name(parent_entity)
        return STA2REST.NAVIGATION_ALIASES.get(
            (parent_entity, navigation_name)
        )

    @staticmethod
    def resolve_inverse_navigation(
        parent_entity: str, navigation_name: str
    ) -> str:
        navigation = STA2REST.resolve_navigation(
            parent_entity, navigation_name
        )
        return navigation.get("inverse_relationship") if navigation else None

    @staticmethod
    def get_default_column_names(entity: str) -> list:
        """
        Get the default column names for a given entity.

        Args:
            entity (str): The entity name.

        Returns:
            list: The default column names.
        """
        select = STA2REST.DEFAULT_SELECT.get(entity, ["*"])
        for old_key, new_key in STA2REST.SELECT_MAPPING.items():
            if old_key in select:
                select.remove(old_key)
                select.append(new_key)

        return select

    @staticmethod
    def convert_entity(entity: str) -> str:
        """
        Converts an entity name from STA format to REST format.

        Args:
            entity (str): The entity name in STA format.

        Returns:
            str: The converted entity name in REST format.
        """
        return STA2REST.ENTITY_MAPPING.get(entity, entity)

    @staticmethod
    def convert_to_database_id(entity: str) -> str:
        # First we convert the entity to lower case
        entity = STA2REST.convert_entity(entity).lower()
        return entity + "_id"

    @staticmethod
    def convert_query(full_path: str) -> str:
        """
        Converts a STA query to a PostgREST query.

        Args:
            sta_query (str): The STA query.

        Returns:
            str: The converted PostgREST query.
        """

        # check if we have a query
        path = full_path
        query = None
        single_result = False
        if "?" in full_path:
            # Split the query from the path
            path, query = full_path.split("?")

        # Parse the uri
        uri = STA2REST.parse_uri(path)

        if not uri:
            raise Exception("Error parsing uri")

        # Check if we have a query
        query_ast = QueryNode(
            None, None, None, None, None, None, None, None, None, None, False
        )
        if query:
            lexer = Lexer(query)
            tokens = lexer.tokenize()
            parser = Parser(tokens)
            query_ast = parser.parse()

        main_entity, main_entity_id = uri["entity"][:2]
        entities = uri["entities"]

        if query_ast.as_of:
            if query_ast.from_to:
                raise ValueError("AS_OF and FROM_TO cannot be used together")

            local_timezone = datetime.now().astimezone().tzinfo

            as_of_value = isoparse(query_ast.as_of.value)

            if as_of_value.tzinfo is None:
                local_datetime = as_of_value.replace(tzinfo=local_timezone)
                utc_datetime = local_datetime.astimezone(timezone.utc)
                query_ast.as_of.value = utc_datetime.isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")
            else:
                utc_datetime = as_of_value.astimezone(timezone.utc)
                query_ast.as_of.value = utc_datetime.isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")

            if isoparse(query_ast.as_of.value) > datetime.now(timezone.utc):
                raise ValueError("AS_OF value cannot be in the future")

            main_entity += "TravelTime"
            entities = [
                (entity[0] + "TravelTime", entity[1], *entity[2:])
                for entity in entities
            ]
            as_of_filter = f"system_time_validity eq {query_ast.as_of.value}"
            query_ast.filter = FilterNode(
                query_ast.filter.filter + f" and {as_of_filter}"
                if query_ast.filter
                else as_of_filter
            )
            if query_ast.expand:
                for identifier in query_ast.expand.identifiers:
                    # Aliased navigations (e.g. Relation/Subject) keep their relationship
                    navigation = STA2REST.resolve_navigation(
                        main_entity, identifier.identifier
                    )
                    if navigation:
                        identifier.relationship_attribute = navigation[
                            "relationship"
                        ]
                        identifier.identifier = navigation["target"]
                    identifier.identifier = STA2REST.ENTITY_MAPPING.get(
                        identifier.identifier, identifier.identifier
                    )
                    identifier.subquery = (
                        QueryNode(
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            True,
                        )
                        if identifier.subquery is None
                        else identifier.subquery
                    )
                    if identifier.identifier != "Commit":
                        identifier.identifier += "TravelTime"
                        identifier.subquery.filter = FilterNode(
                            identifier.subquery.filter.filter
                            + f" and {as_of_filter}"
                            if identifier.subquery.filter
                            else as_of_filter
                        )

        if query_ast.from_to:
            if query_ast.as_of:
                raise ValueError("AS_OF and FROM_TO cannot be used together")

            local_timezone = datetime.now().astimezone().tzinfo

            from_to_value1 = isoparse(query_ast.from_to.value1)
            if from_to_value1.tzinfo is None:
                local_datetime = from_to_value1.replace(tzinfo=local_timezone)
                utc_datetime = local_datetime.astimezone(timezone.utc)
                query_ast.from_to.value1 = utc_datetime.isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")
            else:
                utc_datetime = from_to_value1.astimezone(timezone.utc)
                query_ast.from_to.value1 = utc_datetime.isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")

            from_to_value2 = isoparse(query_ast.from_to.value2)
            if from_to_value2.tzinfo is None:
                local_datetime = from_to_value2.replace(tzinfo=local_timezone)
                utc_datetime = local_datetime.astimezone(timezone.utc)
                query_ast.from_to.value2 = utc_datetime.isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")
            else:
                utc_datetime = from_to_value2.astimezone(timezone.utc)
                query_ast.from_to.value2 = utc_datetime.isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")

            if isoparse(query_ast.from_to.value1) > isoparse(
                query_ast.from_to.value2
            ):
                raise ValueError(
                    "FROM_TO value1 cannot be greater than value2"
                )

            main_entity += "TravelTime"
            entities = [
                (entity[0] + "TravelTime", entity[1], *entity[2:])
                for entity in entities
            ]
            from_to_filter = f"system_time_validity eq ({query_ast.from_to.value1}, {query_ast.from_to.value2})"
            query_ast.filter = FilterNode(
                query_ast.filter.filter + f" and {from_to_filter}"
                if query_ast.filter
                else from_to_filter
            )
            if query_ast.expand:
                if (
                    len(query_ast.expand.identifiers) == 1
                    and query_ast.expand.identifiers[0].identifier == "Commit"
                ):
                    for identifier in query_ast.expand.identifiers:
                        identifier.identifier = STA2REST.ENTITY_MAPPING.get(
                            identifier.identifier, identifier.identifier
                        )
                        identifier.subquery = (
                            QueryNode(
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                True,
                            )
                            if identifier.subquery is None
                            else identifier.subquery
                        )
                else:
                    raise ValueError(
                        "Illegal operation: FROM_TO with expand is only valid for Commit"
                    )

        if DEBUG:
            print(f"Main entity: {main_entity}")

        if entities:
            if not query_ast.expand:
                query_ast.expand = ExpandNode([])

            index = 0

            # Merge the entities with the query
            for entity in entities:
                entity_name = entity[0]
                sub_query = QueryNode(
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    True,
                )
                if entity[1]:
                    sub_query.filter = FilterNode(f"id eq {entity[1]}")

                if query_ast.as_of:
                    as_of_filter = (
                        f"system_time_validity eq {query_ast.as_of.value}"
                    )
                    if sub_query.filter:
                        sub_query.filter = FilterNode(
                            sub_query.filter.filter + f" and {as_of_filter}"
                        )

                if query_ast.from_to:
                    from_to_filter = f"system_time_validity eq ({query_ast.from_to.value1}, {query_ast.from_to.value2})"
                    if sub_query.filter:
                        sub_query.filter = FilterNode(
                            sub_query.filter.filter + f" and {from_to_filter}"
                        )

                # Check if we are the last entity
                if index == len(entities) - 1:
                    # Check if we have a property name
                    if uri["property_name"]:
                        single_result = True
                        # Add the property name to the select node
                        if not query_ast.select:
                            query_ast.select = SelectNode([])
                            query_ast.select.identifiers.append(
                                IdentifierNode(uri["property_name"])
                            )

                query_ast.expand.identifiers.append(
                    ExpandNodeIdentifier(
                        entity_name,
                        sub_query,
                        False,
                        entity[3] if len(entity) > 3 else None,
                    )
                )
                index += 1
        else:
            if uri["property_name"]:
                if not query_ast.select:
                    query_ast.select = SelectNode([])
                query_ast.select.identifiers.append(
                    IdentifierNode(uri["property_name"])
                )

        # Check if we have a filter in the query
        if main_entity_id:
            query_ast.filter = FilterNode(
                query_ast.filter.filter + f" and id eq {main_entity_id}"
                if query_ast.filter
                else f"id eq {main_entity_id}"
            )

            single_result = True

        if uri["single"]:
            single_result = True

        if query_ast.from_to:
            single_result = False

        # Check if query has an expand but not a select and does not have sub entities
        if query_ast.expand and not query_ast.select and not entities:
            # Add default columns to the select node
            default_columns = STA2REST.get_default_column_names(main_entity)
            query_ast.select = SelectNode([])
            for column in default_columns:
                query_ast.select.identifiers.append(IdentifierNode(column))

        if DEBUG:
            print(query_ast)

        if query_ast.result_format and main_entity != "Observation":
            raise ValueError(
                "Illegal operation: $resultFormat is only valid for /Observations"
            )

        # Visit the query ast to convert it
        visitor = NodeVisitor(
            main_entity,
            full_path,
            uri["ref"],
            uri["value"],
            single_result,
            entities,
        )
        query_converted = visitor.visit(query_ast)

        return query_converted

    @staticmethod
    def convert_filter_to_ids_query(full_path: str) -> str:
        """
        Build a SQL statement that selects the DISTINCT primary-key ids of the
        entities a GET on ``full_path`` would return, using the SAME filter
        translator and cross-entity semi-join the GET path uses.

        This deliberately reuses the very same ``$filter`` parsing
        (Lexer/Parser -> FilterVisitor.visit_FilterNode) and the identical
        semi-join construction found in ``NodeVisitor.visit_QueryNode``
        (visitors.py, the ``if node.filter:`` block), so the set of ids returned
        is EXACTLY the set ``GET <full_path>`` matches — including
        cross-entity filters such as ``$filter=Datastream/name eq 'x'``.

        Unlike the GET path it intentionally emits NO ``LIMIT``/``OFFSET``: the
        caller (collection-level bulk delete) must operate on the complete match
        set, not just one page. A malformed ``$filter`` makes the parser /
        visitor raise, which the caller maps to HTTP 400 (never 500), mirroring
        the GET error handling.

        Returns:
            str: a ``SELECT DISTINCT "<table>".id FROM ... WHERE <filter>`` SQL
            string (literal-bound), or ``None`` when there is no filter.
        """
        import app.models as models
        from app.db.sqlalchemy_db import engine
        from sqlalchemy import distinct, select

        path = full_path
        query = None
        if "?" in full_path:
            path, query = full_path.split("?")

        uri = STA2REST.parse_uri(path)
        if not uri:
            raise Exception("Error parsing uri")

        main_entity, _ = uri["entity"]

        query_ast = QueryNode(
            None, None, None, None, None, None, None, None, None, None, False
        )
        if query:
            lexer = Lexer(query)
            tokens = lexer.tokenize()
            parser = Parser(tokens)
            query_ast = parser.parse()

        if not query_ast.filter:
            return None

        id_attr = getattr(getattr(models, main_entity), "id")

        visitor = NodeVisitor(main_entity)
        filter_clause, join_relationships = visitor.visit_FilterNode(
            query_ast.filter, main_entity
        )

        id_query = select(distinct(id_attr))

        if join_relationships:
            id_subquery = select(id_attr)
            for relationship in join_relationships:
                id_subquery = id_subquery.join(relationship)
            id_subquery = id_subquery.where(filter_clause)
            id_query = id_query.where(id_attr.in_(id_subquery))
        else:
            id_query = id_query.where(filter_clause)

        return str(
            id_query.compile(
                dialect=engine.dialect,
                compile_kwargs={"literal_binds": True},
            )
        )

    @staticmethod
    def parse_entity(entity: str):
        # Check if we have an id in the entity and match only the number
        match = re.search(r"\(\d+\)", entity)
        id = None
        if match:
            # Get the id from the match without the brackets
            id = match.group(0)[1:-1]
            # Remove the id from the entity
            entity = entity.replace(match.group(0), "")

        navigation_name = entity

        # Check if the entity is in the ENTITY_MAPPING
        if entity in STA2REST.ENTITY_MAPPING:
            entity = STA2REST.ENTITY_MAPPING[entity]
        else:
            return None

        return (entity, id, navigation_name)

    @staticmethod
    def parse_uri(uri: str) -> str:
        # Split the uri by the '/' character
        version = VERSION
        parts = uri.split(version)
        parts = parts[1]
        parts = parts.split("/")

        # Remove the first part
        parts.pop(0)

        if parts[-1] == "$ref":
            entity_name = parts[-2]
        elif parts[-1] == "$value" and len(parts) >= 3:
            entity_name = parts[-3]
        else:
            entity_name = parts[-1]
        single = False
        entity_name = re.sub(r"\(\d+\)$", "", entity_name)
        if entity_name in STA2REST.SINGLE_ENTITY_NAMES:
            single = True
        # Parse first entity
        first_part = parts.pop(0)
        main_entity = STA2REST.parse_entity(first_part)
        if not main_entity:
            raise InvalidCollectionException(first_part)

        # Check all the entities in the uri
        entities = []
        property_name = ""
        ref = False
        value = False
        for index, entity in enumerate(parts):
            # Parse the entity
            result = STA2REST.parse_entity(entity)
            if result:
                entities.append(result)
            elif entity == "$ref":
                if property_name:
                    raise ValueError(
                        "Error parsing uri: $ref after property name"
                    )
                ref = True
            elif entity == "$value":
                if property_name:
                    value = True
                else:
                    raise ValueError(
                        "Error parsing uri: $value without property name"
                    )
            else:
                property_name += entity
                if (
                    index < len(parts) - 1
                    and parts[index + 1] != "$ref"
                    and parts[index + 1] != "$value"
                ):
                    property_name += "/"
        # Reverse order of entities
        if entities:
            path_entities = [main_entity] + entities
            main_entity = path_entities[-1]
            entities = []
            for index in range(len(path_entities) - 2, -1, -1):
                source_entity = path_entities[index]
                target_entity = path_entities[index + 1]
                inverse_relationship = STA2REST.resolve_inverse_navigation(
                    source_entity[0],
                    target_entity[2],
                )
                entities.append((*source_entity, inverse_relationship))

        return {
            "version": version,
            "entity": main_entity,
            "entities": entities,
            "property_name": property_name,
            "ref": ref,
            "value": value,
            "single": single,
        }


if __name__ == "__main__":
    """
    Example usage of the STA2REST module.

    This example converts a STA query to a REST query.
    """
    query = "/v1.1/Datastreams(1)/Observations(1)/resultTime"
    print("QUERY", query)
    print("CONVERTED", STA2REST.convert_query(query))
