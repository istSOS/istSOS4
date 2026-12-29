import asyncio

import pytest
from app.v1.endpoints.update.functions import (
    update_historical_location_entity,
    update_location_entity,
    update_thing_entity,
)


class _DummyTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeRelationConnection:
    def __init__(
        self,
        thing_locations=None,
        location_historical_locations=None,
    ):
        self.thing_locations = set(thing_locations or ())
        self.historical_locations = []
        self.location_historical_locations = set(
            location_historical_locations or ()
        )
        self.queries = []
        self._next_hl_id = 100

    def transaction(self):
        return _DummyTransaction()

    async def execute(self, query, *args):
        normalized = " ".join(query.split())
        self.queries.append((normalized, args))

        if (
            'UPDATE sensorthings."Thing_Location"' in normalized
            or 'UPDATE sensorthings."Location_HistoricalLocation"'
            in normalized
        ):
            raise AssertionError(
                f"Unexpected UPDATE on join table: {normalized}"
            )

        if 'DELETE FROM sensorthings."Thing_Location"' in normalized:
            if "WHERE thing_id = $1" in normalized:
                thing_id = args[0]
                self.thing_locations = {
                    pair
                    for pair in self.thing_locations
                    if pair[0] != thing_id
                }
            elif "WHERE location_id = $1" in normalized:
                location_id = args[0]
                self.thing_locations = {
                    pair
                    for pair in self.thing_locations
                    if pair[1] != location_id
                }
        elif 'INSERT INTO sensorthings."Thing_Location"' in normalized:
            thing_id, location_id = args
            self.thing_locations.add((thing_id, location_id))
        elif (
            'DELETE FROM sensorthings."Location_HistoricalLocation"'
            in normalized
        ):
            hl_id = args[0]
            self.location_historical_locations = {
                pair
                for pair in self.location_historical_locations
                if pair[1] != hl_id
            }
        elif (
            'INSERT INTO sensorthings."Location_HistoricalLocation"'
            in normalized
        ):
            if '("historicallocation_id", "location_id")' in normalized:
                hl_id, location_id = args
            else:
                location_id, hl_id = args
            self.location_historical_locations.add((location_id, hl_id))

    async def fetchval(self, query, *args):
        normalized = " ".join(query.split())
        self.queries.append((normalized, args))

        if (
            'UPDATE sensorthings."Thing_Location"' in normalized
            or 'UPDATE sensorthings."Location_HistoricalLocation"'
            in normalized
        ):
            raise AssertionError(
                f"Unexpected UPDATE on join table: {normalized}"
            )

        if 'INSERT INTO sensorthings."HistoricalLocation"' in normalized:
            hl_id = self._next_hl_id
            self._next_hl_id += 1
            thing_id = args[0]
            commit_id = args[1] if len(args) > 1 else None
            self.historical_locations.append((hl_id, thing_id, commit_id))
            return hl_id

        if normalized.startswith('UPDATE sensorthings."'):
            return 1

        raise AssertionError(f"Unexpected fetchval query: {normalized}")


def test_update_thing_multiple_locations_creates_single_historical_location():
    conn = _FakeRelationConnection(thing_locations={(1, 10)})
    payload = {"Locations": [{"@iot.id": 20}, {"@iot.id": 30}]}

    asyncio.run(update_thing_entity(conn, 1, payload))

    assert conn.thing_locations == {(1, 20), (1, 30)}
    assert conn.historical_locations == [(100, 1, None)]
    assert conn.location_historical_locations == {(20, 100), (30, 100)}
    assert "Locations" not in payload


def test_update_thing_replaces_multiple_existing_locations_with_one():
    conn = _FakeRelationConnection(thing_locations={(2, 10), (2, 20), (9, 10)})
    payload = {"Locations": [{"@iot.id": 30}]}

    asyncio.run(update_thing_entity(conn, 2, payload))

    assert conn.thing_locations == {(2, 30), (9, 10)}
    assert conn.historical_locations == [(100, 2, None)]
    assert conn.location_historical_locations == {(30, 100)}


def test_update_thing_deduplicates_locations_and_passes_commit_id():
    conn = _FakeRelationConnection(thing_locations={(1, 10)})
    payload = {
        "Locations": [{"@iot.id": 20}, {"@iot.id": 20}, {"@iot.id": 30}],
        "commit_id": 42,
    }

    asyncio.run(update_thing_entity(conn, 1, payload))

    assert conn.thing_locations == {(1, 20), (1, 30)}
    assert conn.historical_locations == [(100, 1, 42)]
    assert conn.location_historical_locations == {(20, 100), (30, 100)}


def test_update_thing_empty_locations_clears_links_without_historical_location():
    conn = _FakeRelationConnection(thing_locations={(1, 10), (1, 20)})
    payload = {"Locations": []}

    asyncio.run(update_thing_entity(conn, 1, payload))

    assert conn.thing_locations == set()
    assert conn.historical_locations == []
    assert conn.location_historical_locations == set()


def test_update_location_replaces_multiple_existing_things():
    conn = _FakeRelationConnection(thing_locations={(1, 5), (2, 5), (1, 99)})
    payload = {"Things": [{"@iot.id": 3}, {"@iot.id": 4}], "commit_id": 7}

    asyncio.run(update_location_entity(conn, 5, payload))

    assert conn.thing_locations == {(3, 5), (4, 5), (1, 99)}
    assert conn.historical_locations == [(100, 3, 7), (101, 4, 7)]
    assert conn.location_historical_locations == {(5, 100), (5, 101)}
    assert "Things" not in payload
    assert payload["gen_foi_id"] is None


def test_update_historical_location_replaces_multiple_existing_locations():
    conn = _FakeRelationConnection(
        location_historical_locations={(10, 50), (20, 50), (10, 60)}
    )
    payload = {"Locations": [{"@iot.id": 30}, {"@iot.id": 40}]}

    asyncio.run(update_historical_location_entity(conn, 50, payload))

    assert conn.location_historical_locations == {
        (30, 50),
        (40, 50),
        (10, 60),
    }
    assert "Locations" not in payload


def test_single_dict_relation_payloads_supported():
    conn_thing = _FakeRelationConnection(thing_locations={(1, 10), (1, 11)})
    asyncio.run(
        update_thing_entity(conn_thing, 1, {"Locations": {"@iot.id": 20}})
    )
    assert conn_thing.thing_locations == {(1, 20)}

    conn_loc = _FakeRelationConnection(thing_locations={(1, 5), (2, 5)})
    asyncio.run(
        update_location_entity(conn_loc, 5, {"Things": {"@iot.id": 3}})
    )
    assert conn_loc.thing_locations == {(3, 5)}

    conn_hl = _FakeRelationConnection(
        location_historical_locations={(10, 50), (20, 50)}
    )
    asyncio.run(
        update_historical_location_entity(
            conn_hl, 50, {"Locations": {"@iot.id": 30}}
        )
    )
    assert conn_hl.location_historical_locations == {(30, 50)}


@pytest.mark.parametrize(
    "func,key,bad_value",
    [
        (update_thing_entity, "Locations", "invalid"),
        (update_thing_entity, "Locations", [123]),
        (
            update_thing_entity,
            "Locations",
            [{"@iot.id": 1, "name": "extra"}],
        ),
        (update_thing_entity, "Locations", [{"@iot.id": "1"}]),
        (update_thing_entity, "Locations", [{"@iot.id": True}]),
        (update_thing_entity, "Locations", [{"@iot.id": None}]),
        (update_location_entity, "Things", [{"@iot.id": "2"}]),
        (
            update_historical_location_entity,
            "Locations",
            [{"@iot.id": False}],
        ),
    ],
)
def test_invalid_relation_payload_raises_before_sql(func, key, bad_value):
    conn = _FakeRelationConnection()
    with pytest.raises(ValueError):
        asyncio.run(func(conn, 1, {key: bad_value}))
    assert conn.queries == []
