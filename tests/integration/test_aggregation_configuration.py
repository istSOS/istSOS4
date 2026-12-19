"""/Aggregations and /Datastreams(id)/Aggregates over HTTP against a real PostgreSQL.

Runs on disposable databases only.

Set AGGREGATION_TEST_DSN to a disposable PostgreSQL/PostGIS server whose login
can create and drop databases and roles. No existing database is modified:
each mode gets a uniquely named database loaded from the istSOS4 schema files
and database/istsos_aggregation.sql, dropped at the end.

Datastreams seeded for every test:
    1, 2  samplingFrequency PT10M, no constraints
    3     samplingFrequency PT10M, 2 constraints
    4     no properties (no samplingFrequency)
"""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import asyncpg
import pytest
from app.db.asyncpg_db import get_pool, get_pool_w
from app.v1.endpoints import aggregation_functions as configurations
from app.v1.endpoints.create import aggregation as create_configuration
from app.v1.endpoints.delete import aggregation as delete_configuration
from app.v1.endpoints.exception_handlers import register_exception_handlers
from app.v1.endpoints.read import aggregate as read_aggregates
from app.v1.endpoints.read import aggregation as read_configuration
from app.v1.endpoints.update import aggregation as update_configuration
from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]
ADMIN_DSN = os.getenv("AGGREGATION_TEST_DSN")
pytestmark = pytest.mark.skipif(
    not ADMIN_DSN,
    reason="Set AGGREGATION_TEST_DSN to a disposable test server",
)
CONFIGURATION_ROUTERS = (
    read_configuration.v1,
    create_configuration.v1,
    update_configuration.v1,
    delete_configuration.v1,
    read_aggregates.v1,
)


async def execute(database, sql, *args, fetch=False):
    """Run one statement on the test database (fetch=True returns the rows)."""
    connection = await asyncpg.connect(ADMIN_DSN, database=database)
    try:
        method = connection.fetch if fetch else connection.execute
        return await method(sql, *args)
    finally:
        await connection.close()


def run(store, sql, *args, fetch=False):
    """Synchronous wrapper of execute for the tests."""
    return asyncio.run(execute(store[0], sql, *args, fetch=fetch))


@pytest.fixture(
    scope="module",
    params=[False, True],
    ids=["unversioned-duplicates-allowed", "versioned"],
)
def store(request):
    """A disposable database with the istSOS4 and aggregation schemas."""
    versioned = request.param
    name = "agg_config_test_" + uuid.uuid4().hex[:12]
    login = name + "_admin"

    async def setup():
        admin = await asyncpg.connect(ADMIN_DSN)
        try:
            await admin.execute(f'CREATE DATABASE "{name}";')
            existing_role = await admin.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='administrator')"
            )
        finally:
            await admin.close()
        connection = await asyncpg.connect(
            ADMIN_DSN,
            database=name,
            server_settings={
                "custom.versioning": str(int(versioned)),
                "custom.authorization": "0",
                "custom.network": "0",
                "custom.duplicates": str(int(not versioned)),
                "custom.epsg": "4326",
                "custom.user": login,
                "custom.password": "disposable-test-only",
            },
        )
        try:
            schema = (ROOT / "database/istsos_schema.sql").read_text()
            # PostgreSQL roles are cluster-wide; the schema is database-local.
            if existing_role:
                schema = schema.replace(
                    'CREATE ROLE "administrator" WITH CREATEROLE;', ""
                )
            await connection.execute(schema)
            for path in (
                ROOT / "database/istsos_auth.sql",
                ROOT / "database/istsos_schema_versioning.sql",
                ROOT / "database/istsos_aggregation.sql",
            ):
                await connection.execute(path.read_text())
            if versioned:
                await connection.execute(
                    """INSERT INTO sensorthings."Commit" (id, author, message, "actionType")
                    VALUES (1, 'test', 'Seed', 'CREATE');"""
                )
            cols = ", commit_id" if versioned else ""
            vals = ", 1" if versioned else ""
            await connection.execute(f"""
                INSERT INTO sensorthings."Thing" (id, name, description{cols}) VALUES (1, 'test', 'test'{vals});
                INSERT INTO sensorthings."Sensor" (id, name, description, "encodingType", metadata{cols})
                    VALUES (1, 'test', 'test', 'text/plain', 'test'{vals});
                INSERT INTO sensorthings."ObservedProperty" (id, name, definition, description{cols})
                    VALUES (1, 'test', 'test', 'test'{vals});
            """)
        finally:
            await connection.close()

    async def cleanup():
        connection = await asyncpg.connect(ADMIN_DSN)
        try:
            await connection.execute(
                f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE);'
            )
            await connection.execute(f'DROP ROLE IF EXISTS "{login}";')
        finally:
            await connection.close()

    try:
        asyncio.run(setup())
        yield name, versioned
    finally:
        asyncio.run(cleanup())


@pytest.fixture
def client(store):
    """HTTP client on the /Aggregations routes, with clean configurations and Datastreams 1-4."""
    name, versioned = store
    cols = ", commit_id" if versioned else ""
    vals = ", 1" if versioned else ""
    asyncio.run(
        execute(
            name,
            f"""
        TRUNCATE aggregation.datastream_configuration RESTART IDENTITY CASCADE;
        TRUNCATE aggregation.observations_10min, aggregation.observations_1hour,
            aggregation.observations_1day, aggregation.observations_7days,
            aggregation.observations_1month, aggregation.observations_1year;
        INSERT INTO sensorthings."Datastream"
            (id, name, description, "unitOfMeasurement", "observationType", properties,
             thing_id, sensor_id, observedproperty_id{cols})
        VALUES
            (1, 'test-1', 'test', '{{}}', 'test', '{{"samplingFrequency": "PT10M"}}', 1, 1, 1{vals}),
            (2, 'test-2', 'test', '{{}}', 'test', '{{"samplingFrequency": "PT10M"}}', 1, 1, 1{vals}),
            (3, 'test-3', 'test', '{{}}', 'test',
             '{{"samplingFrequency": "PT10M", "constraints": [{{}}, {{}}]}}', 1, 1, 1{vals}),
            (4, 'test-4', 'test', '{{}}', 'test', NULL, 1, 1, 1{vals})
        ON CONFLICT (id) DO NOTHING;
    """,
        )
    )

    @asynccontextmanager
    async def lifespan(application):
        application.state.pool = await asyncpg.create_pool(
            ADMIN_DSN, database=name, min_size=1, max_size=3
        )
        try:
            yield
        finally:
            await application.state.pool.close()

    application = FastAPI(lifespan=lifespan)
    register_exception_handlers(application)
    for router in CONFIGURATION_ROUTERS:
        application.include_router(router)

    async def get_test_pool():
        return application.state.pool

    application.dependency_overrides[get_pool] = get_test_pool
    application.dependency_overrides[get_pool_w] = get_test_pool
    with TestClient(application) as http:
        yield http


def post(client, **overrides):
    """POST a sampled configuration for Datastream 1, with some properties changed."""
    return client.post(
        "/Aggregations",
        json={"datastreamId": 1, "minInputQuality": 2, **overrides},
    )


def test_create_returns_the_stored_configuration_with_defaults(client):
    created = post(client)
    assert created.status_code == 201, created.text
    document = created.json()
    assert created.headers["location"] == document["@iot.selfLink"]
    assert document["@iot.selfLink"].endswith(
        f"/Aggregations({document['id']})"
    )
    assert document["Datastream@iot.navigationLink"].endswith(
        "/Datastreams(1)"
    )
    assert document["Aggregates@iot.navigationLink"].endswith(
        "/Datastreams(1)/Aggregates"
    )
    assert "ReferenceDatastream@iot.navigationLink" not in document
    assert {
        key: document[key] for key in configurations.DEFAULTS
    } == configurations.DEFAULTS
    assert document["datastreamId"] == 1 and document["minInputQuality"] == 2
    assert document["initialized"] is False
    assert client.get(f"/Aggregations({document['id']})").json() == document


def test_every_property_round_trips(client):
    created = post(
        client,
        datastreamId=3,
        enabled=False,
        ignoreQuality=True,
        minInputQuality=0,
        forceQuality=255,
        minCoverage=0.8,
        maxConsecutiveMissing=0,
        boundaryMode="left_closed",
        label="left",
        utcOffsetMinutes=-300,
        startTime="2026-01-01T00:00:00+01:00",
        endTime="2027-01-01T00:00:00Z",
        missingValues=[],
    )
    assert created.status_code == 201, created.text
    document = client.get(f"/Aggregations({created.json()['id']})").json()
    assert document["enabled"] is False and document["ignoreQuality"] is True
    assert document["forceQuality"] == 255 and document["minCoverage"] == 0.8
    assert (
        document["maxConsecutiveMissing"] == 0
        and document["minInputQuality"] == 0
    )
    assert (
        document["boundaryMode"],
        document["label"],
        document["utcOffsetMinutes"],
    ) == (
        "left_closed",
        "left",
        -300,
    )
    assert document["startTime"] == "2025-12-31T23:00:00+00:00"
    assert document["endTime"] == "2027-01-01T00:00:00+00:00"
    assert document["missingValues"] == []


def test_event_configuration(client):
    created = post(
        client, datastreamId=4, mode="event", referenceDatastreamId=1
    )
    assert created.status_code == 201, created.text
    document = created.json()
    assert (
        document["mode"] == "event" and document["referenceDatastreamId"] == 1
    )
    assert document["ReferenceDatastream@iot.navigationLink"].endswith(
        "/Datastreams(1)"
    )


def test_sampled_needs_a_sampling_frequency(client):
    response = post(client, datastreamId=4)
    assert response.status_code == 400
    assert "samplingFrequency" in response.json()["message"]


def test_missing_datastreams_and_duplicates(client):
    assert post(client, datastreamId=99).status_code == 400
    response = post(
        client, datastreamId=4, mode="event", referenceDatastreamId=99
    )
    assert response.status_code == 400
    assert "referenceDatastreamId" in response.json()["message"]
    assert post(client).status_code == 201
    duplicate = post(client, minInputQuality=3)
    assert duplicate.status_code == 409
    assert "already has" in duplicate.json()["message"]


def test_force_quality_must_fit_the_datastream_mask(client):
    assert (
        post(client, forceQuality=16).status_code == 400
    )  # no constraints: at most 15
    assert post(client, forceQuality=15).status_code == 201
    assert (
        post(client, datastreamId=3, forceQuality=256).status_code == 400
    )  # 2 constraints: at most 255
    assert post(client, datastreamId=3, forceQuality=255).status_code == 201


def test_validation_errors_write_nothing(client, store):
    assert post(client, minCoverage=0).status_code == 400
    assert post(client, mode="event").status_code == 400
    assert post(client, initialized=True).status_code == 400
    assert (
        run(
            store,
            "SELECT count(*) FROM aggregation.datastream_configuration",
            fetch=True,
        )[0][0]
        == 0
    )


def test_patch_changes_only_enabled(client):
    document = post(client, minCoverage=0.8).json()
    path = f"/Aggregations({document['id']})"
    disabled = client.patch(path, json={"enabled": False})
    assert disabled.status_code == 200, disabled.text
    assert disabled.json() == document | {"enabled": False}
    refused = client.patch(path, json={"enabled": True, "minCoverage": 0.5})
    assert refused.status_code == 400
    assert "delete it and create it again" in refused.json()["message"]
    assert client.get(path).json()["enabled"] is False
    assert client.patch(path, json={"enabled": True}).json()["enabled"] is True
    assert (
        client.patch("/Aggregations(999)", json={"enabled": False}).status_code
        == 404
    )


def test_patch_keeps_initialized(client, store):
    document = post(client).json()
    run(
        store,
        "UPDATE aggregation.datastream_configuration SET initialized=true WHERE id=$1",
        document["id"],
    )
    patched = client.patch(
        f"/Aggregations({document['id']})", json={"enabled": False}
    ).json()
    assert patched["initialized"] is True


def test_reenabling_uses_global_watermark_without_changing_enabled_checkpoints(
    client, store
):
    document = post(client).json()
    path = f"/Aggregations({document['id']})"
    previous = datetime(2026, 11, 25, 10, tzinfo=UTC)
    current = datetime(2026, 11, 25, 11, tzinfo=UTC)
    run(
        store,
        "UPDATE aggregation.datastream_configuration SET initialized=true, checkpoint=$1 WHERE id=$2",
        previous,
        document["id"],
    )
    run(store, "UPDATE aggregation.service_state SET watermark=$1", current)
    assert client.patch(path, json={"enabled": True}).status_code == 200
    assert run(
        store,
        "SELECT checkpoint FROM aggregation.datastream_configuration WHERE id=$1",
        document["id"],
        fetch=True,
    )[0][0] == previous
    assert client.patch(path, json={"enabled": False}).status_code == 200
    assert client.patch(path, json={"enabled": True}).status_code == 200
    assert run(
        store,
        "SELECT checkpoint FROM aggregation.datastream_configuration WHERE id=$1",
        document["id"],
        fetch=True,
    )[0][0] == current


@pytest.mark.parametrize("with_watermark", [False, True])
def test_checkpoint_migration_preserves_existing_progress(
    client, store, with_watermark
):
    first = post(client, datastreamId=1).json()
    second = post(client, datastreamId=2).json()
    watermark = (
        datetime(2026, 11, 25, 10, tzinfo=UTC) if with_watermark else None
    )
    migration = (
        ROOT / "database" / "migrate_aggregation_checkpoints.sql"
    ).read_text()
    migration = migration.replace("BEGIN;", "", 1).replace("COMMIT;", "", 1)

    async def verify():
        connection = await asyncpg.connect(ADMIN_DSN, database=store[0])
        transaction = connection.transaction()
        await transaction.start()
        try:
            await connection.execute(
                "UPDATE aggregation.datastream_configuration SET initialized=true WHERE id=$1",
                first["id"],
            )
            await connection.execute(
                "UPDATE aggregation.service_state SET watermark=$1", watermark
            )
            await connection.execute(
                "ALTER TABLE aggregation.datastream_configuration DROP COLUMN checkpoint"
            )
            await connection.execute(migration)
            rows = await connection.fetch(
                "SELECT id, checkpoint FROM aggregation.datastream_configuration ORDER BY id"
            )
            assert [(row["id"], row["checkpoint"]) for row in rows] == [
                (first["id"], watermark),
                (second["id"], None),
            ]
        finally:
            await transaction.rollback()
            await connection.close()

    asyncio.run(verify())


def test_delete_keeps_results_and_recreate_starts_from_scratch(client, store):
    document = post(client).json()
    run(
        store,
        "UPDATE aggregation.datastream_configuration SET initialized=true WHERE id=$1",
        document["id"],
    )
    run(
        store,
        """
        INSERT INTO aggregation.observations_1hour
            (datastream_id, bucket_start, bucket_end, evaluated_until,
             count_total, count_numeric, count_accepted, count_value, result_quality, constraint_count)
        VALUES (1, '2026-11-25T09:00Z', '2026-11-25T10:00Z', '2026-11-25T10:00Z', 0, 0, 0, 0, 0, 0)
    """,
    )
    path = f"/Aggregations({document['id']})"
    assert client.delete(path).status_code == 204
    assert client.get(path).status_code == 404
    assert client.delete(path).status_code == 404
    rows = run(
        store,
        "SELECT count(*) FROM aggregation.observations_1hour WHERE datastream_id=1",
        fetch=True,
    )
    assert rows[0][0] == 1
    recreated = post(client).json()
    assert (
        recreated["id"] != document["id"] and recreated["initialized"] is False
    )


def test_list_filters_and_pagination(client):
    for datastream in (1, 2, 3):
        assert (
            post(
                client, datastreamId=datastream, enabled=datastream != 2
            ).status_code
            == 201
        )
    page = client.get("/Aggregations", params={"$top": 2}).json()
    assert [item["datastreamId"] for item in page["value"]] == [1, 2]
    assert (
        "%24skip=2" in page["@iot.nextLink"]
        or "$skip=2" in page["@iot.nextLink"]
    )
    assert (
        "@iot.nextLink"
        not in client.get(
            "/Aggregations", params={"$top": 2, "$skip": 2}
        ).json()
    )
    enabled = client.get("/Aggregations", params={"enabled": "true"}).json()[
        "value"
    ]
    assert [item["datastreamId"] for item in enabled] == [1, 3]
    one = client.get("/Aggregations", params={"datastreamId": 2}).json()[
        "value"
    ]
    assert [item["datastreamId"] for item in one] == [2]


def test_datastream_deletion_cascades_configuration(client, store):
    document = post(client, datastreamId=2).json()
    run(store, 'DELETE FROM sensorthings."Datastream" WHERE id=2;')
    assert client.get(f"/Aggregations({document['id']})").status_code == 404


def test_all_routes_require_an_administrator(client, monkeypatch):
    monkeypatch.setattr(configurations, "AUTHORIZATION", 1)
    for method, path, options in (
        ("get", "/Aggregations", {}),
        ("get", "/Aggregations(1)", {}),
        (
            "post",
            "/Aggregations",
            {"json": {"datastreamId": 1, "minInputQuality": 2}},
        ),
        ("patch", "/Aggregations(1)", {"json": {"enabled": False}}),
        ("delete", "/Aggregations(1)", {}),
    ):
        response = getattr(client, method)(path, **options)
        assert response.status_code == 403, response.text


def test_missing_schema_returns_an_actionable_503(client, store):
    run(
        store,
        "ALTER TABLE aggregation.datastream_configuration RENAME TO configuration_test_hidden;",
    )
    try:
        response = client.get("/Aggregations")
        assert response.status_code == 503, response.text
        assert "database/istsos_aggregation.sql" in response.text
    finally:
        run(
            store,
            "ALTER TABLE aggregation.configuration_test_hidden RENAME TO datastream_configuration;",
        )


def insert_hourly(store, datastream, start_hour, values=None, open_until=None):
    """One hourly result row on 2026-11-30 (UTC hours): values = (count, sum, min, max) or None."""
    start = datetime(2026, 11, 30, start_hour, tzinfo=UTC)
    end = start + timedelta(hours=1)
    count, total, low, high = values if values else (None,) * 4
    accepted = count if values else 2
    average = total / count if values else None
    run(
        store,
        """INSERT INTO aggregation.observations_1hour
            (datastream_id, bucket_start, bucket_end, evaluated_until, count_total,
             count_numeric, count_accepted, count_value, sum_value, min_value, max_value,
             avg_value, expected_count, coverage, max_gap, result_quality, constraint_count)
        VALUES ($1, $2, $3, $4, 6, 6, $5, $6,
                $7, $8, $9, $10, 6, $11, 1, 3, 0)""",
        datastream,
        start,
        end,
        open_until or end,
        accepted,
        count,
        total,
        low,
        high,
        average,
        accepted / 6,
    )


def aggregates(client, datastream, **params):
    """GET /Datastreams(datastream)/Aggregates with the given query parameters."""
    return client.get(f"/Datastreams({datastream})/Aggregates", params=params)


def test_aggregates_label_right_offset_and_minus_999(client, store):
    post(client, utcOffsetMinutes=60)
    insert_hourly(store, 1, 9, (6, 12.0, 1.0, 3.0))
    insert_hourly(store, 1, 10)  # not valid: statistics NULL
    insert_hourly(
        store,
        1,
        11,
        (6, 6.0, 0.5, 1.5),
        open_until=datetime(2026, 11, 30, 11, 40, tzinfo=UTC),
    )
    response = aggregates(client, 1, **{"$func": "sum", "$interval": "PT1H"})
    assert response.status_code == 200, response.text
    items = response.json()["value"]
    assert [item["phenomenonTime"] for item in items] == [
        "2026-11-30T11:00:00+01:00",
        "2026-11-30T12:00:00+01:00",
        "2026-11-30T13:00:00+01:00",
    ]
    assert [item["result"] for item in items] == [12.0, -999.9, 6.0]
    first = items[0]["parameters"]
    assert first["bucketStart"] == "2026-11-30T10:00:00+01:00"
    assert first["bucketEnd"] == "2026-11-30T11:00:00+01:00"
    assert (first["countTotal"], first["countAccepted"], first["maxGap"]) == (
        6,
        6,
        1,
    )
    assert first["open"] is False and items[2]["parameters"]["open"] is True
    assert items[0]["resultTime"].endswith("+01:00")


def test_aggregates_count_is_the_values_used(client, store):
    post(client)
    insert_hourly(store, 1, 9, (6, 12.0, 1.0, 3.0))
    insert_hourly(store, 1, 10)
    items = aggregates(
        client, 1, **{"$func": "count", "$interval": "PT1H"}
    ).json()["value"]
    assert [item["result"] for item in items] == [6, -999.9]
    assert items[1]["parameters"]["countAccepted"] == 2


def test_aggregates_filter_follows_the_label(client, store):
    post(client, datastreamId=1)
    post(client, datastreamId=2, label="left", utcOffsetMinutes=0)
    for datastream in (1, 2):
        insert_hourly(store, datastream, 9, (6, 12.0, 1.0, 3.0))
        insert_hourly(store, datastream, 10, (6, 6.0, 0.5, 1.5))
    query = {
        "$func": "max",
        "$interval": "PT1H",
        "$filter": "phenomenonTime ge 2026-11-30T10:00:00Z",
    }
    right = aggregates(client, 1, **query).json()["value"]
    assert [item["phenomenonTime"] for item in right] == [
        "2026-11-30T11:00:00+01:00",
        "2026-11-30T12:00:00+01:00",
    ]
    left = aggregates(client, 2, **query).json()["value"]
    assert [item["phenomenonTime"] for item in left] == [
        "2026-11-30T10:00:00+00:00"
    ]
    assert left[0]["result"] == 1.5


def test_aggregates_of_a_disabled_configuration_stay_readable(client, store):
    document = post(client).json()
    insert_hourly(store, 1, 9, (6, 12.0, 1.0, 3.0))
    client.patch(f"/Aggregations({document['id']})", json={"enabled": False})
    response = aggregates(client, 1, **{"$func": "avg", "$interval": "PT1H"})
    assert (
        response.status_code == 200
        and response.json()["value"][0]["result"] == 2.0
    )


def test_aggregates_not_found(client):
    query = {"$func": "sum", "$interval": "PT1H"}
    assert (
        "Datastream 99 not found"
        in aggregates(client, 99, **query).json()["message"]
    )
    missing = aggregates(client, 1, **query)
    assert missing.status_code == 404
    assert "No aggregation configured" in missing.json()["message"]
    assert aggregates(client, 1, **{"$interval": "PT1H"}).status_code == 400


def test_aggregates_skip_intervals_not_longer_than_the_sampling(client):
    """Datastream 1 is sampled every 10 minutes: no PT10M, PT1H still served."""
    post(client)
    skipped = aggregates(client, 1, **{"$func": "sum", "$interval": "PT10M"})
    assert skipped.status_code == 400
    assert "not aggregated on PT10M" in skipped.json()["message"]
    served = aggregates(client, 1, **{"$func": "sum", "$interval": "PT1H"})
    assert served.status_code == 200, served.text
    # An event series keeps every interval.
    post(client, datastreamId=4, mode="event", referenceDatastreamId=1)
    event = aggregates(client, 4, **{"$func": "sum", "$interval": "PT10M"})
    assert event.status_code == 200, event.text


def test_a_caller_role_does_not_stay_on_pooled_connections(
    client, store, monkeypatch
):
    """asyncpg's RESET ALL keeps a SET ROLE: every request must give the role back."""
    viewer = "agg_viewer_" + uuid.uuid4().hex[:12]
    run(
        store,
        f"""CREATE ROLE "{viewer}";
        GRANT USAGE ON SCHEMA sensorthings, aggregation TO "{viewer}";
        GRANT SELECT ON sensorthings."Datastream", aggregation.observations_1hour TO "{viewer}";""",
    )

    async def viewer_role(connection, current_user):
        """Switch to the test viewer, like set_role does for a real caller."""
        await connection.execute(f'SET ROLE "{viewer}";')

    monkeypatch.setattr(read_aggregates, "ANONYMOUS_VIEWER", 1)
    monkeypatch.setattr(read_aggregates, "set_role", viewer_role)
    try:
        post(client)
        insert_hourly(store, 1, 9, (6, 12.0, 1.0, 3.0))
        query = {"$func": "avg", "$interval": "PT1H"}
        # More requests than pooled connections, so each connection is reused.
        for attempt in range(5):
            response = aggregates(client, 1, **query)
            assert response.status_code == 200, (attempt, response.text)
        listed = client.get("/Aggregations")
        assert listed.status_code == 200, listed.text
    finally:
        run(store, f'DROP OWNED BY "{viewer}"; DROP ROLE "{viewer}";')


# --- the JSON built by PostgreSQL matches the former Python serialization -----

REFERENCE_ROWS = (
    # hour, (count, sum, min, max, avg) or None or "zero", coverage, calculated_at, open
    (
        9,
        (6, 0.1 + 0.2, -3.25, 4.0, 8.799999999999997),
        4 / 6,
        datetime(2026, 11, 30, 9, 43, 12, 345678, tzinfo=UTC),
        False,
    ),
    (10, None, 0.5, datetime(2026, 11, 30, 10, 50, tzinfo=UTC), False),
    (11, "zero", None, datetime(2026, 11, 30, 11, 5, 0, 1, tzinfo=UTC), True),
    (
        12,
        (3, 123456.789012345678, 1e-7, 123456.0, 41152.263004115226),
        1 / 3,
        datetime(2026, 11, 30, 13, 0, tzinfo=UTC),
        False,
    ),
)


def insert_reference_rows(store, datastream):
    """Hourly rows with floating-point noise, NULL and zero statistics, microseconds and open buckets."""
    for hour, values, coverage, calculated_at, provisional in REFERENCE_ROWS:
        start = datetime(2026, 11, 30, hour, tzinfo=UTC)
        end = start + timedelta(hours=1)
        if values == "zero":
            count, total, low, high, average = 0, 0.0, 0.0, 0.0, 0.0
            accepted, expected = 0, None
        elif values is None:
            count = total = low = high = average = None
            accepted, expected = 2, 6
        else:
            count, total, low, high, average = values
            accepted, expected = count, 6
        run(
            store,
            """INSERT INTO aggregation.observations_1hour
                (datastream_id, bucket_start, bucket_end, evaluated_until, count_total,
                 count_numeric, count_accepted, count_value, sum_value, min_value, max_value,
                 avg_value, expected_count, coverage, max_gap, result_quality,
                 constraint_count, calculated_at)
            VALUES ($1, $2, $3, $4, 6, 6, $5, $6, $7, $8, $9, $10, $11, $12, 2, 3, 0, $13)""",
            datastream,
            start,
            end,
            start + timedelta(minutes=40) if provisional else end,
            accepted,
            count,
            total,
            low,
            high,
            average,
            expected,
            coverage if expected else None,
            calculated_at,
        )


def reference_items(
    store, datastream, function, select, label, offset_minutes
):
    """The former Python serialization (kept here as the reference) of the stored rows."""
    zone = timezone(timedelta(minutes=offset_minutes))

    def local_time(value):
        return value.astimezone(zone).isoformat()

    def clean(value):
        return float(f"{value:.12g}") if isinstance(value, float) else value

    column = read_aggregates.FUNCTIONS[function]
    rows = run(
        store,
        f"""SELECT *, COALESCE({column}::double precision, -999.9) AS result
            FROM aggregation.observations_1hour WHERE datastream_id = $1
            ORDER BY {read_aggregates.LABEL_COLUMNS[label]}""",
        datastream,
        fetch=True,
    )
    items = []
    for row in rows:
        result = clean(row["result"])
        if function == "count" and result != -999.9:
            result = int(result)
        item = {
            "phenomenonTime": local_time(
                row[read_aggregates.LABEL_COLUMNS[label]]
            ),
            "resultTime": local_time(row["calculated_at"]),
            "result": result,
            "resultQuality": row["result_quality"],
            "parameters": {
                "bucketStart": local_time(row["bucket_start"]),
                "bucketEnd": local_time(row["bucket_end"]),
                "evaluatedUntil": local_time(row["evaluated_until"]),
                "open": row["evaluated_until"] < row["bucket_end"],
                "countTotal": row["count_total"],
                "countNumeric": row["count_numeric"],
                "countAccepted": row["count_accepted"],
                "expectedCount": row["expected_count"],
                "coverage": clean(row["coverage"]),
                "maxGap": row["max_gap"],
            },
            "Datastream@iot.navigationLink": f"{configurations.base_url()}/Datastreams({datastream})",
        }
        items.append({key: item[key] for key in select})
    return items


@pytest.mark.parametrize(
    "label, offset_minutes",
    [("right", 60), ("left", 0), ("right", -330)],
)
@pytest.mark.parametrize("function", ["sum", "avg", "min", "max", "count"])
def test_aggregates_match_the_python_serialization(
    client, store, function, label, offset_minutes
):
    post(client, label=label, utcOffsetMinutes=offset_minutes)
    insert_reference_rows(store, 1)
    response = aggregates(
        client, 1, **{"$func": function, "$interval": "PT1H"}
    )
    assert response.status_code == 200, response.text
    assert response.headers["content-type"] == "application/json"
    expected = reference_items(
        store, 1, function, read_aggregates.OUTPUT, label, offset_minutes
    )
    assert response.json() == {"value": expected}
    # Same numbers and types: counts are integers, the other statistics floats.
    for got, want in zip(response.json()["value"], expected):
        assert (
            type(got["result"]) is type(want["result"])
            or got["result"] == want["result"]
        )


def test_aggregates_select_keeps_only_and_in_order_the_requested_fields(
    client, store
):
    post(client)
    insert_reference_rows(store, 1)
    items = aggregates(
        client,
        1,
        **{
            "$func": "avg",
            "$interval": "PT1H",
            "$select": "result,phenomenonTime,result",
        },
    ).json()["value"]
    assert [list(item) for item in items] == [
        ["result", "phenomenonTime"]
    ] * len(REFERENCE_ROWS)
    assert items[0] == {
        "result": 8.8,
        "phenomenonTime": "2026-11-30T11:00:00+01:00",
    }


def test_aggregates_paging_count_and_order(client, store):
    post(client)
    insert_reference_rows(store, 1)
    query = {"$func": "max", "$interval": "PT1H", "$select": "phenomenonTime"}
    first = aggregates(
        client, 1, **query, **{"$top": "3", "$count": "true"}
    ).json()
    assert first["@iot.count"] == len(REFERENCE_ROWS)
    assert len(first["value"]) == 3 and "%24skip=3" in first["@iot.nextLink"]
    last = aggregates(client, 1, **query, **{"$top": "3", "$skip": "3"}).json()
    assert [item["phenomenonTime"] for item in last["value"]] == [
        "2026-11-30T14:00:00+01:00"
    ]
    assert "@iot.nextLink" not in last
    empty = aggregates(client, 1, **query, **{"$top": "0"}).json()
    assert empty["value"] == [] and "@iot.nextLink" in empty
    descending = aggregates(
        client, 1, **query, **{"$orderby": "result desc"}
    ).json()["value"]
    assert [item["phenomenonTime"] for item in descending] == [
        "2026-11-30T14:00:00+01:00",  # 123456.0
        "2026-11-30T11:00:00+01:00",  # 4.0
        "2026-11-30T13:00:00+01:00",  # 0 (empty event bucket)
        "2026-11-30T12:00:00+01:00",  # -999.9
    ]
    nothing = aggregates(
        client,
        1,
        **query,
        **{"$filter": "phenomenonTime gt 2030-01-01T00:00:00Z"},
    ).json()
    assert nothing == {"value": []}
