"""Keeping Datastream.last_foi_id / observedArea in step with new Observations.

Every Observation insert records its FeatureOfInterest on the Datastream
(update_datastream_last_foi_id): last_foi_id, and observedArea grown to cover
the FoI. The decision to write is made in that one UPDATE statement: write
when the FoI differs from last_foi_id, or when observedArea is NULL (deleting
every Observation of a Datastream resets observedArea but keeps last_foi_id).

For the auto-generated FoI, last_foi_id and observedArea are read with the
Location row, so the usual case (same FoI as the previous Observation) needs
no further query, and nothing scans the Observation table.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest
from app.v1.endpoints.create import bulk_observation, functions

GEN_FOI_ID = 7


class FakeConnection:
    """A Datastream whose Thing stands at a Location with gen_foi_id 7."""

    def __init__(self, last_foi_id, has_observations=True):
        self.last_foi_id = last_foi_id
        self.has_observations = has_observations
        self.queries = []

    def location_row(self):
        return {
            "id": 1,
            "name": "Station",
            "description": "Synthetic station",
            "encodingType": "application/geo+json",
            "location": '{"type":"Point","coordinates":[0,0]}',
            "properties": None,
            "gen_foi_id": GEN_FOI_ID,
            "last_foi_id": self.last_foi_id,
            # Deleting every Observation recomputes observedArea to NULL.
            "observed_area_missing": not self.has_observations,
        }

    @asynccontextmanager
    async def transaction(self):
        yield

    async def fetch(self, query, *args):
        self.queries.append(query)
        if 'FROM sensorthings."Observation"' in query:
            return [{"id": 1}] if self.has_observations else []
        if "ST_AsGeoJSON" in query:
            row = self.location_row()
            if "l.ID" in query:  # get_foi_id reads a 7-column tuple
                return [tuple(list(row.values())[:7])]
            return [row]
        raise AssertionError(f"unexpected fetch: {query}")

    async def fetchval(self, query, *args):
        self.queries.append(query)
        if "SELECT last_foi_id" in query:
            return self.last_foi_id
        raise AssertionError(f"unexpected fetchval: {query}")

    async def execute(self, query, *args):
        self.queries.append(query)
        return "UPDATE 1"

    def observation_queries(self):
        return [q for q in self.queries if '"Observation"' in q]

    def datastream_updates(self):
        update = 'UPDATE sensorthings."Datastream"'
        return [q for q in self.queries if update in q]


def generate(connection):
    payload = {"datastream_id": 3}
    asyncio.run(functions.generate_feature_of_interest(payload, connection))
    assert payload["featuresofinterest_id"] == GEN_FOI_ID


def test_same_foi_as_last_observation_needs_only_the_location_query():
    connection = FakeConnection(last_foi_id=GEN_FOI_ID)
    generate(connection)
    assert len(connection.queries) == 1, connection.queries
    assert connection.observation_queries() == []
    assert connection.datastream_updates() == []


def test_thing_moved_to_a_location_with_existing_foi_updates_datastream():
    # The Datastream already has Observations at another FoI (5); the Thing
    # now stands at a Location whose FoI (7) was generated for another
    # Datastream. observedArea must grow to cover FoI 7.
    connection = FakeConnection(last_foi_id=5)
    generate(connection)
    assert len(connection.datastream_updates()) == 1, connection.queries
    assert connection.observation_queries() == []


@pytest.mark.parametrize("last_foi_id", [None, GEN_FOI_ID])
def test_first_observation_or_all_deleted_updates_the_datastream(last_foi_id):
    connection = FakeConnection(last_foi_id, has_observations=False)
    generate(connection)
    assert connection.datastream_updates(), connection.queries


def test_bulk_get_foi_id_reuses_the_foi_without_further_queries():
    # insertBulkObservation records the FoI on the Datastream after the insert.
    connection = FakeConnection(last_foi_id=GEN_FOI_ID)
    foi_id = asyncio.run(bulk_observation.get_foi_id(3, connection))
    assert foi_id == GEN_FOI_ID
    assert len(connection.queries) == 1, connection.queries


def test_update_datastream_last_foi_id_decides_in_one_statement():
    connection = FakeConnection(last_foi_id=GEN_FOI_ID)
    asyncio.run(functions.update_datastream_last_foi_id(connection, 9, 3))
    assert len(connection.queries) == 1, connection.queries
    query = " ".join(connection.queries[0].split())
    assert (
        'd.last_foi_id IS DISTINCT FROM f.id OR d."observedArea" IS NULL'
        in query
    ), query
