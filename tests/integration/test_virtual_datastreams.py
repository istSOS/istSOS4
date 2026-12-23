"""Virtual Datastream integration on a disposable PostgreSQL/PostGIS server."""

import asyncio
import json
import math
import os
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from app import parse_internal_origin
from app.db.asyncpg_db import get_pool, get_pool_w
from app.utils import utils
from app.v1.api import v1
from app.virtual_datastreams.query import read_observations
from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]
DSN = os.getenv("VIRTUAL_TEST_DSN")
pytestmark = pytest.mark.skipif(
    not DSN, reason="Set VIRTUAL_TEST_DSN to a disposable PostgreSQL/PostGIS server."
)
STAMP = "2026-01-01T00:00:00Z"
NEXT = "2026-01-01T00:01:00Z"
MEASUREMENT = "http://www.opengis.net/def/observationType/OGC-OM/2.0/OM_Measurement"


def definition(*ids, expression="T + P"):
    sources = [
        {"alias": alias, "datastreamId": value}
        for alias, value in zip(("T", "P", "H"), ids)
    ]
    return {
        "virtual": {"sources": sources, "expressions": [{"expression": expression}]}
    }


class Pool:
    def __init__(self, database):
        self.database = database

    @asynccontextmanager
    async def acquire(self):
        connection = await asyncpg.connect(DSN, database=self.database)
        try:
            yield connection
        finally:
            await connection.close()


@pytest.fixture(scope="module")
def database(versioned=False):
    name = f"virtual_test_{uuid4().hex[:12]}"
    role = f"{name}_app"
    settings = {
        "custom.versioning": str(int(versioned)),
        "custom.authorization": "0",
        "custom.network": "0",
        "custom.duplicates": "1",
        "custom.epsg": "4326",
        "custom.user": role,
        "custom.password": "disposable-test-only",
    }

    async def setup():
        admin = await asyncpg.connect(DSN)
        try:
            await admin.execute(f'CREATE DATABASE "{name}"')
            exists = await admin.fetchval(
                "SELECT EXISTS(SELECT FROM pg_roles WHERE rolname='administrator')"
            )
        finally:
            await admin.close()
        connection = await asyncpg.connect(DSN, database=name, server_settings=settings)
        try:
            sql = (ROOT / "database/istsos_schema.sql").read_text()
            if exists:
                sql = sql.replace('CREATE ROLE "administrator" WITH CREATEROLE;', "")
            await connection.execute(sql)
            for file in (
                "istsos_auth.sql",
                "istsos_schema_versioning.sql",
                "istsos_aggregation.sql",
                "istsos_virtual_observation_guard.sql",
                "istsos_virtual_observation_guard.sql",
            ):
                await connection.execute((ROOT / "database" / file).read_text())
            if versioned:
                await connection.execute("""
                    INSERT INTO sensorthings."Commit" (id, author, message, "actionType")
                    VALUES (1, 'test', 'Seed', 'CREATE');
                """)
            column = ", commit_id" if versioned else ""
            commit = ", 1" if versioned else ""
            await connection.execute(f"""
                INSERT INTO sensorthings."Thing" (id, name, description{column}) VALUES (1, 'thing', 'thing'{commit});
                INSERT INTO sensorthings."Sensor" (id, name, description, "encodingType", metadata{column})
                VALUES (1, 'sensor', 'sensor', 'text/plain', 'test'{commit});
                INSERT INTO sensorthings."ObservedProperty" (id, name, description, definition{column})
                VALUES (1, 'property', 'property', 'https://example.invalid/property'{commit});
                INSERT INTO sensorthings."FeaturesOfInterest" (id, name, description, "encodingType", feature{column})
                VALUES (1, 'site one', 'site', 'application/geo+json', ST_SetSRID(ST_Point(1, 1), 4326){commit}),
                       (2, 'site two', 'site', 'application/geo+json', ST_SetSRID(ST_Point(2, 2), 4326){commit});
            """)
        finally:
            await connection.close()

    async def cleanup():
        admin = await asyncpg.connect(DSN)
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        finally:
            await admin.close()

    try:
        asyncio.run(setup())
        yield Pool(name)
    finally:
        asyncio.run(cleanup())


@pytest.fixture
def client(database):
    app = FastAPI()
    app.mount("/v1.1", v1)
    v1.dependency_overrides[get_pool] = lambda: database
    v1.dependency_overrides[get_pool_w] = lambda: database
    try:
        with TestClient(app, raise_server_exceptions=False) as http:
            yield http
    finally:
        v1.dependency_overrides.clear()


def run(database, query, *args, fetch=False):
    async def statement():
        async with database.acquire() as connection:
            return await (connection.fetch if fetch else connection.execute)(
                query, *args
            )

    return asyncio.run(statement())


def stream(client, name, properties=None):
    payload = {
        "name": name,
        "description": name,
        "observationType": MEASUREMENT,
        "unitOfMeasurement": {
            "name": "unit",
            "symbol": "u",
            "definition": "https://example.invalid/u",
        },
        "Thing": {"@iot.id": 1},
        "Sensor": {"@iot.id": 1},
        "ObservedProperty": {"@iot.id": 1},
    }
    if properties is not None:
        payload["properties"] = properties
    response = client.post("/v1.1/Datastreams", json=payload)
    assert response.status_code == 201, response.text
    return int(response.headers["location"].split("(")[-1].split(")")[0])


def sample(client, source, time, result, quality=40, foi=1):
    response = client.post(
        f"/v1.1/Datastreams({source})/Observations",
        json={
            "phenomenonTime": time,
            "result": result,
            "resultQuality": json.dumps(quality),
            "resultTime": NEXT,
            "FeatureOfInterest": {"@iot.id": foi},
            "parameters": {"sourceOnly": True},
        },
    )
    assert response.status_code == 201, response.text
    return int(response.headers["location"].split("(")[-1].split(")")[0])


def test_virtual_http_alignment_and_odata(client, database):
    t, p, h = [stream(client, f"read {i}") for i in range(3)]
    first = sample(client, t, STAMP, 12, 100)
    sample(client, t, NEXT, 5, 80)
    sample(client, p, NEXT, 3, 40)
    sample(client, p, f"{NEXT}/2026-01-01T00:02:00Z", 4, 0)
    inherited = sample(client, h, STAMP, 100, 0, foi=2)
    properties = definition(t, p, h, expression="T if T > 10 else P")
    sources = properties["virtual"]["sources"]
    sources.insert(0, sources.pop())
    target = stream(client, "computed", properties)
    path = f"/v1.1/Datastreams({target})/Observations"
    response = client.get(path, params={"$count": "true", "$top": 1})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["@iot.count"] == 3 and "@iot.nextLink" in body
    obs = body["value"][0]
    assert (obs["@iot.id"], obs["result"], obs["resultQuality"]) == (inherited, 12, 100)
    assert "@iot.selfLink" not in obs and "sourceOnly" not in obs["parameters"]
    assert obs["Datastream@iot.navigationLink"].endswith(f"/Datastreams({target})")
    assert obs["FeatureOfInterest@iot.navigationLink"].endswith(
        "/FeaturesOfInterest(2)"
    )
    assert [source["used"] for source in obs["parameters"]["virtual"]["sources"]] == [
        False,
        True,
        False,
    ]
    assert client.get(body["@iot.nextLink"]).json()["value"][0]["result"] == 3
    assert client.get(f"/v1.1/Observations({first})").json()["result"] == 12
    filtered = client.get(
        path,
        params={
            "$filter": f"phenomenonTime ge {NEXT} and (result gt 1 or resultQuality eq 0)",
            "$orderby": "result desc",
            "$select": "result,resultQuality",
            "$count": "true",
        },
    ).json()
    assert filtered == {
        "value": [{"result": 3, "resultQuality": 40}, {"result": -999.9, "resultQuality": 0}],
        "@iot.count": 2,
    }
    assert client.get(path, params={"$top": 0, "$count": "true"}).json() == {
        "value": [],
        "@iot.count": 3,
    }
    assert (
        client.get(path, params={"$select": "phenomenonTime", "$skip": 2})
        .json()["value"][0]["phenomenonTime"]
        .count("/")
        == 1
    )
    for option in ("$as_of", "$from_to", "$expand", "$resultFormat", "$bogus"):
        assert client.get(path, params={option: "x"}).status_code == 400
    assert client.get(path + f"({first})").status_code == 400
    assert (
        client.get(
            f"/v1.1/Datastreams({target})", params={"$expand": "Observations"}
        ).status_code
        == 400
    )
    assert (
        client.get("/v1.1/Datastreams", params={"$expand": "Observations"}).status_code
        == 400
    )
    assert (
        client.get(
            "/v1.1/Things(1)", params={"$expand": "Datastreams($expand=Observations)"}
        ).status_code
        == 400
    )
    assert (
        client.get(
            f"/v1.1/Datastreams({t})", params={"$expand": "Observations"}
        ).status_code
        == 200
    )

    dynamic = client.get(
        f"/v1.1/Datastreams({target})",
        params={"$select": "phenomenonTime,resultTime,observedArea"},
    )
    assert dynamic.status_code == 200, dynamic.text
    assert dynamic.json()["phenomenonTime"].startswith("2026-01-01T00:00:00")
    assert dynamic.json()["resultTime"].startswith("2026-01-01T00:01:00")
    run(
        database,
        """
        UPDATE sensorthings."Datastream" SET "observedArea" = ST_SetSRID(ST_Point(id, 1), 4326)
        WHERE id = ANY($1::bigint[])
    """,
        [t, p],
    )
    area = client.get(
        f"/v1.1/Datastreams({target})", params={"$select": "observedArea"}
    ).json()
    assert area["observedArea"]["type"] == "MultiPoint"
    collection = client.get(
        "/v1.1/Datastreams",
        params={
            "$select": "@iot.id,observedArea",
            "$filter": f"phenomenonTime ge {STAMP}",
        },
    )
    assert collection.status_code == 200, collection.text
    assert any(
        row["@iot.id"] == target and row["observedArea"]["type"] == "MultiPoint"
        for row in collection.json()["value"]
    )
    sample(client, t, STAMP, 19)
    assert client.get(path).status_code == 409


def test_absolute_continuations_follow_the_configured_access_origin(client, monkeypatch):
    internal = "http://api:5000"
    monkeypatch.setattr(utils, "INTERNAL_ORIGIN", parse_internal_origin(internal))
    physical = stream(client, "Pagination origin source")
    sample(client, physical, STAMP, 1)
    sample(client, physical, NEXT, 2)
    virtual = stream(client, "Pagination origin virtual", definition(physical, expression="T"))

    for path in (
        "/v1.1/Datastreams",
        f"/v1.1/Datastreams({physical})/Observations",
        f"/v1.1/Datastreams({virtual})/Observations",
    ):
        for host, origin in (("api:5000", internal), ("public.test", utils.HOSTNAME)):
            page = client.get(path, params={"$top": 1}, headers={"Host": host}).raise_for_status().json()
            link = page["@iot.nextLink"]
            assert link.startswith(origin + path + "?")
            following = client.get(link, headers={"Host": host}).raise_for_status().json()
            assert following["value"][0]["@iot.id"] != page["value"][0]["@iot.id"]
            if path.endswith("/Observations"):
                assert "@iot.nextLink" not in following


def test_virtual_time_bounds_compare_scalar_timestamps(client):
    source = stream(client, "Temporal bounds source")
    sample(client, source, STAMP, 1)
    sample(client, source, NEXT, 2)
    later = "2026-01-01T00:02:00Z"
    last = "2026-01-01T00:03:00Z"
    sample(client, source, f"{NEXT}/{later}", 3)
    sample(client, source, f"{NEXT}/{last}", 4)
    sample(client, source, f"{later}/{last}", 5)
    target = stream(client, "Temporal bounds virtual", definition(source, expression="T"))
    path = f"/v1.1/Datastreams({target})/Observations"

    def query(path, predicate, top=1):
        response = client.get(path, params={
            "$filter": predicate, "$orderby": "phenomenonTime asc",
            "$top": top, "$count": "true",
        })
        response.raise_for_status()
        page = response.json()
        count = page["@iot.count"]
        results = [row["result"] for row in page["value"]]
        while link := page.get("@iot.nextLink"):
            page = client.get(link).raise_for_status().json()
            results.extend(row["result"] for row in page["value"])
        assert len(results) == count
        return results

    cases = {
        "lt": ([1], [1]),
        "le": ([1, 2, 3, 4], [1, 2]),
        "gt": ([5], [3, 4, 5]),
        "ge": ([2, 3, 4, 5], [2, 3, 4, 5]),
        "eq": ([2, 3, 4], [2]),
        "ne": ([1, 5], [1, 3, 4, 5]),
    }
    for operator, (lower, upper) in cases.items():
        assert query(path, f"lower(phenomenonTime) {operator} {NEXT}") == lower
        assert query(path, f"upper(phenomenonTime) {operator} {NEXT}") == upper
    assert query(path, f"{NEXT} ge lower(phenomenonTime) and upper(phenomenonTime) gt {NEXT}") == [3, 4]
    assert query(path, f"lower(phenomenonTime) ge {NEXT} and lower(phenomenonTime) le {NEXT}") == [2, 3, 4]
    assert query(path, f"phenomenonTime eq {NEXT}") == [2, 3, 4]
    assert query(path, f"phenomenonTime le {NEXT}") == [1, 2]
    assert query(path, f"{NEXT} lt upper(phenomenonTime)") == [3, 4, 5]

    physical = f"/v1.1/Datastreams({source})/Observations"
    assert query(physical, f"phenomenonTime le {NEXT}", top=10) == [1, 2]


def test_variable_lookup_contributors_and_rounded_filters(client, database):
    t, p, h = [stream(client, f"variable source {i}") for i in range(3)]
    before = "2025-12-31T23:59:00Z"
    later = "2026-01-01T00:02:00Z"
    sample(client, t, before, 2, 40)
    sample(client, p, before, 3, 30)
    sample(client, h, before, 1.999, 20)
    sample(client, t, STAMP, 2, 40)
    sample(client, p, STAMP, 3, 30)
    selector_id = sample(client, h, STAMP, 2, 20)
    run(database, 'UPDATE sensorthings."Observation" SET "resultTime" = $1::text::timestamptz WHERE id = $2',
        later, selector_id)
    sample(client, t, NEXT, -2, 40)
    sample(client, t, later, 2, 40)
    sample(client, p, later, 3, 30)
    sample(client, h, later, 3, 20)
    properties = definition(t, p, h, expression="T if T < 0 else T + P + A")
    boundary = "2026-01-01T01:00:00+01:00"
    properties["virtual"].update(resultPrecision=1, variables={
        "selector": "H",
        "rows": [
            {"validFrom": boundary, "lower": 2, "upper": 3, "values": {"A": 0.05, "B": 9}},
            {"validTo": boundary, "upper": 2, "values": {"A": 1, "B": 9}},
        ],
    })
    target = stream(client, "combined variables", properties)
    ds = f"/v1.1/Datastreams({target})"
    path = ds + "/Observations"
    body = client.get(path, params={"$top": 2, "$count": "true"}).raise_for_status().json()
    assert body["@iot.count"] == 4
    old, matched = body["value"]
    assert old["result"] == 6 and matched["result"] == 5.1
    assert matched["resultQuality"] == 20
    assert matched["resultTime"].startswith(later.removesuffix("Z"))
    details = matched["parameters"]["virtual"]
    assert [contributor["used"] for contributor in details["sources"]] == [True, True, True]
    assert details["variables"] == {
        "selector": "H", "validFrom": boundary, "validTo": None, "lower": 2, "upper": 3,
        "values": {"A": 0.05},
    }
    lazy, gap = client.get(body["@iot.nextLink"]).raise_for_status().json()["value"]
    assert lazy["result"] == -2 and lazy["resultQuality"] == 40
    assert "variables" not in lazy["parameters"]["virtual"]
    assert gap["parameters"]["virtual"]["variables"] is None
    assert gap["parameters"]["virtual"]["diagnostic"] == "no_variable_row"
    assert (gap["result"], gap["resultQuality"]) == (-999.9, 0)
    filtered = client.get(path, params={
        "$filter": f"lower(phenomenonTime) ge {STAMP} and result eq 5.1",
        "$select": "result,resultQuality", "$orderby": "result desc", "$count": "true",
    }).raise_for_status().json()
    assert filtered == {"@iot.count": 1, "value": [{"result": 5.1, "resultQuality": 20}]}
    properties["virtual"]["variables"]["rows"].reverse()
    assert client.patch(ds, json={"properties": properties}).status_code == 200
    assert client.get(path, params={"$filter": f"lower(phenomenonTime) eq {STAMP}"}).json()["value"] == [matched]
    assert client.get(path, params={
        "$filter": f"lower(phenomenonTime) ge {STAMP} and (result eq 6 or lower(phenomenonTime) eq {STAMP})",
        "$select": "result",
    }).raise_for_status().json()["value"] == [{"result": 5.1}]


@pytest.mark.parametrize("mode", ["static", "temporal", "numerical"])
def test_variable_lookup_modes_and_rounding(client, mode):
    source = stream(client, f"{mode} variables source")
    sample(client, source, STAMP, 0, 15)
    sample(client, source, NEXT, 1, 15)
    properties = definition(source, expression="A if T == 0 else -A")
    if mode == "static":
        variables = {"rows": [{"values": {"A": 2.675}}]}
    elif mode == "temporal":
        variables = {"rows": [
            {"validTo": NEXT, "values": {"A": 2.675}},
            {"validFrom": NEXT, "values": {"A": 2.675}},
        ]}
    else:
        variables = {"selector": "T", "rows": [
            {"lower": index, "upper": index + 1, "values": {"A": 2.675}}
            for index in reversed(range(127))
        ]}
    properties["virtual"].update(variables=variables, resultPrecision=2)
    target = stream(client, f"{mode} variables", properties)
    ds = f"/v1.1/Datastreams({target})"
    path = ds + "/Observations"
    response = client.get(path, params={"$select": "result"}).raise_for_status()
    assert response.json()["value"] == [{"result": 2.68}, {"result": -2.68}]
    properties["virtual"]["resultPrecision"] = 10**50
    assert client.patch(ds, json={"properties": properties}).status_code == 200
    assert client.get(path, params={"$select": "result"}).raise_for_status().json()["value"] == [
        {"result": 2.675}, {"result": -2.675}
    ]


def test_lifecycle_deleted_sources_and_native_math(client):
    t, p = stream(client, "lifecycle t"), stream(client, "lifecycle p")
    sample(client, t, STAMP, 10)
    sample(client, p, STAMP, 0, 5)
    target = stream(client, "lifecycle virtual", definition(t, p, expression="T / P"))
    path = f"/v1.1/Datastreams({target})"
    row = client.get(path + "/Observations").json()["value"][0]
    assert (
        row["result"],
        row["resultQuality"],
        row["parameters"]["virtual"]["diagnostic"],
    ) == (-999.9, 0, "division_by_zero")
    for expr, expected, diagnostic in [
        ("T if T > 0 or 1/0 > 0 else P", 10, None),
        ("T if T > 0 else 1e308 * 1e308", 10, None),
        ("T / P if P != 0 else None", -999.9, "null_result"),
        ("sqrt(-T)", -999.9, "invalid_sqrt"),
        ("(-T) ** 0.5", -999.9, "invalid_power"),
        ("log(0)", -999.9, "invalid_log"),
        ("T * 1e308", -999.9, "non_finite_result"),
        ("1e308 + 1e308", -999.9, "non_finite_result"),
        ("T / 1e-320", -999.9, "non_finite_result"),
        ("1e-300 * 1e-300", -999.9, "non_finite_result"),
        ("10 ** 400", -999.9, "non_finite_result"),
        ("exp(1000)", -999.9, "non_finite_result"),
        ("exp(-1000)", -999.9, "non_finite_result"),
        ("max(T, P) + mean(T, P) + log10(100)", 17, None),
    ]:
        assert (
            client.patch(
                path, json={"properties": definition(t, p, expression=expr)}
            ).status_code
            == 200
        )
        row = client.get(path + "/Observations").json()["value"][0]
        assert (row["result"], row["parameters"]["virtual"]["diagnostic"]) == (
            expected,
            diagnostic,
        )
    assert client.patch(path, json={"properties": definition(t, p)}).status_code == 200
    assert client.patch(path, json={"properties": {}}).status_code == 400
    put = {
        "name": "lifecycle virtual",
        "description": "test",
        "observationType": MEASUREMENT,
        "unitOfMeasurement": {
            "name": "u",
            "symbol": "u",
            "definition": "https://example.invalid/u",
        },
    }
    assert client.put(path, json=put).status_code == 400
    assert (
        client.put(path, json={**put, "properties": definition(t, p)}).status_code
        == 200
    )
    assert (
        client.patch(path, json={"properties": definition(t, target)}).status_code
        == 400
    )
    assert (
        client.patch(path, json={"properties": definition(t, 99999999)}).status_code
        == 400
    )
    assert (
        client.patch(
            f"/v1.1/Datastreams({t})", json={"properties": definition(p)}
        ).status_code
        == 400
    )
    assert (
        client.patch(
            f"/v1.1/Datastreams({t})", json={"properties": json.dumps(definition(p))}
        ).status_code
        == 400
    )
    assert client.delete(f"/v1.1/Datastreams({p})").status_code == 200
    row = client.get(path + "/Observations").json()["value"][0]
    assert (row["result"], row["resultQuality"]) == (-999.9, 0)
    assert row["parameters"]["virtual"]["diagnostic"] == "missing_source_observation"
    assert row["parameters"]["virtual"]["sources"][1]["status"] == "deleted_source"
    assert client.delete(f"/v1.1/Datastreams({t})").status_code == 200
    assert client.get(path + "/Observations").json() == {"value": []}


def test_missing_formula_and_quality_independence(client, database, monkeypatch):
    from app.v1.endpoints.read import read

    source = stream(client, "quality input")
    observation = sample(client, source, STAMP, 3, 17)
    run(
        database,
        'UPDATE sensorthings."Observation" SET "resultNumber" = NULL WHERE id = $1',
        observation,
    )
    target = stream(client, "quality virtual", definition(source, expression="T * 2"))
    path = f"/v1.1/Datastreams({target})"

    def no_virtual_cache(*_):
        pytest.fail("Virtual dispatch accessed the URL-only query cache")

    monkeypatch.setattr(read, "REDIS", True)
    monkeypatch.setattr(read.redis, "get", no_virtual_cache)
    row = client.get(path + "/Observations").json()["value"][0]
    assert (row["result"], row["resultQuality"]) == (-999.9, 0)
    assert row["parameters"]["virtual"]["diagnostic"] == "null_result"
    assert (
        client.patch(
            path, json={"properties": definition(source, expression="42")}
        ).status_code
        == 200
    )
    row = client.get(path + "/Observations").json()["value"][0]
    assert (row["result"], row["resultQuality"], row["resultTime"]) == (42, None, None)
    properties = definition(source, expression="T")
    properties["virtual"]["expressions"][0]["validFrom"] = NEXT
    assert client.patch(path, json={"properties": properties}).status_code == 200
    row = client.get(path + "/Observations").json()["value"][0]
    assert (row["result"], row["resultQuality"]) == (-999.9, 0)
    assert row["parameters"]["virtual"]["diagnostic"] == "no_valid_expression"


def test_source_nodata_never_reaches_ast_or_selector(client):
    t, p = stream(client, "NoData T"), stream(client, "NoData P")
    sample(client, t, STAMP, 4)
    sample(client, p, STAMP, -999.9, 0)
    properties = definition(t, p, expression="P * 2")
    properties["virtual"]["resultPrecision"] = 0
    target = stream(client, "NoData virtual", properties)
    ds = f"/v1.1/Datastreams({target})"
    path = ds + "/Observations"
    body = client.get(path, params={"$filter": "result eq -999.9 and resultQuality eq 0",
                                    "$orderby": "result asc", "$count": "true"}).raise_for_status().json()
    assert body["@iot.count"] == 1
    row = body["value"][0]
    assert (row["result"], row["resultQuality"]) == (-999.9, 0)
    assert row["parameters"]["virtual"]["diagnostic"] == "source_no_data"
    properties["virtual"]["expressions"][0]["expression"] = "T + A"
    properties["virtual"]["variables"] = {"selector": "P", "rows": [{"values": {"A": 1}}]}
    assert client.patch(ds, json={"properties": properties}).status_code == 200
    row = client.get(path).raise_for_status().json()["value"][0]
    assert row["result"] == -999.9 and row["resultQuality"] == 0
    assert row["parameters"]["virtual"]["diagnostic"] == "variable_selector_unavailable"
    assert row["parameters"]["virtual"]["variables"] is None

    properties["virtual"]["expressions"][0]["expression"] = "T if T > 0 else T + A"
    assert client.patch(ds, json={"properties": properties}).status_code == 200
    row = client.get(path).raise_for_status().json()["value"][0]
    assert row["result"] == 4 and row["resultQuality"] == 40
    assert "variables" not in row["parameters"]["virtual"]


def test_near_float_limits_keep_representable_results(client):
    source = stream(client, "Floating-point limit source")
    sample(client, source, STAMP, 709)
    target = stream(client, "Floating-point limit virtual", definition(source, expression="exp(T)"))
    ds = f"/v1.1/Datastreams({target})"
    for expression, expected in [
        ("exp(T)", math.exp(709)),
        ("exp(-744)", math.exp(-744)),
        ("1e154 * 1e154", 1e308),
        ("(-10)**307", -1e307),
    ]:
        client.patch(ds, json={"properties": definition(source, expression=expression)}).raise_for_status()
        row = client.get(ds + "/Observations").raise_for_status().json()["value"][0]
        assert float(row["result"]) == pytest.approx(expected, rel=1e-12, abs=0)
        assert row["parameters"]["virtual"]["diagnostic"] is None


def test_read_only_rest_and_database(client, database):
    source = stream(client, "writer")
    observation = sample(client, source, STAMP, 3)
    target = stream(client, "read only", definition(source, expression="T * 2"))
    path = f"/v1.1/Datastreams({target})"
    sample_payload = {
        "phenomenonTime": STAMP,
        "result": 6,
        "FeatureOfInterest": {"@iot.id": 1},
    }
    assert client.post(path + "/Observations", json=sample_payload).status_code == 400
    assert (
        client.post(
            "/v1.1/Observations",
            json={**sample_payload, "Datastream": {"@iot.id": target}},
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/v1.1/FeaturesOfInterest(1)/Observations",
            json={**sample_payload, "Datastream": {"@iot.id": target}},
        ).status_code
        == 400
    )
    for endpoint in ("BulkObservations", "CreateObservations"):
        body = [
            {
                "Datastream": {"@iot.id": target},
                "components": ["phenomenonTime", "result"],
                "dataArray": [[STAMP, 6]],
            }
        ]
        assert client.post(f"/v1.1/{endpoint}", json=body).status_code == 400
    assert (
        client.patch(
            path, json={"Observations": [{"@iot.id": observation}]}
        ).status_code
        == 400
    )
    assert (
        client.patch(
            f"/v1.1/Observations({observation})",
            json={"Datastream": {"@iot.id": target}},
        ).status_code
        == 400
    )
    assert client.delete(path + f"/Observations({observation})").status_code == 405

    for query, args in [
        (
            'INSERT INTO sensorthings."Observation" ("resultType", datastream_id, featuresofinterest_id) VALUES (0, $1, 1)',
            (target,),
        ),
        (
            'UPDATE sensorthings."Observation" SET datastream_id = $1 WHERE id = $2',
            (target, observation),
        ),
    ]:
        with pytest.raises(
            asyncpg.CheckViolationError, match="Virtual observations are read-only"
        ):
            run(database, query, *args)

    async def copy():
        async with database.acquire() as connection:
            with pytest.raises(asyncpg.CheckViolationError):
                await connection.copy_records_to_table(
                    "Observation",
                    schema_name="sensorthings",
                    records=[(0, source, 1), (0, target, 1)],
                    columns=["resultType", "datastream_id", "featuresofinterest_id"],
                )

    asyncio.run(copy())
    assert client.get(path + "/Observations").json()["value"][0]["result"] == 6


def test_caller_rls_and_sensor_trigger(client, database):
    source, restricted = (
        stream(client, "RLS source"),
        stream(client, "RLS hidden source"),
    )
    visible_id = sample(client, source, STAMP, 12, 70, foi=1)
    hidden_id = sample(client, source, NEXT, 6, 1, foi=2)
    sample(client, restricted, NEXT, 90, 0, foi=2)
    properties = definition(source, restricted, expression="T if T > 0 else P")
    target = stream(client, "RLS target", properties)

    async def test_role():
        async with database.acquire() as connection:
            transaction = connection.transaction()
            await transaction.start()
            try:
                await connection.execute(f"""
                    CREATE ROLE virtual_test_reader NOLOGIN;
                    GRANT USAGE ON SCHEMA sensorthings TO virtual_test_reader;
                    GRANT SELECT ON sensorthings."Datastream", sensorthings."Observation",
                        sensorthings."FeaturesOfInterest" TO virtual_test_reader;
                    GRANT USAGE ON sensorthings."Observation_id_seq" TO virtual_test_reader;
                    GRANT INSERT ON sensorthings."Observation" TO virtual_test_reader;
                    ALTER TABLE sensorthings."Datastream" ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE sensorthings."Observation" ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE sensorthings."FeaturesOfInterest" ENABLE ROW LEVEL SECURITY;
                    CREATE POLICY virtual_stream_access ON sensorthings."Datastream"
                        FOR SELECT TO virtual_test_reader USING (id = {source});
                    CREATE POLICY virtual_obs_access ON sensorthings."Observation"
                        FOR SELECT TO virtual_test_reader USING (id = {visible_id} AND id <> {hidden_id});
                    CREATE POLICY virtual_obs_ingest ON sensorthings."Observation"
                        FOR INSERT TO virtual_test_reader WITH CHECK (true);
                    CREATE POLICY virtual_foi_access ON sensorthings."FeaturesOfInterest"
                        FOR SELECT TO virtual_test_reader USING (id = 2);
                    SET LOCAL ROLE virtual_test_reader;
                """)
                assert not await connection.fetchval(
                    'SELECT EXISTS(SELECT FROM sensorthings."Datastream" WHERE id = $1)',
                    target,
                )
                with pytest.raises(
                    asyncpg.CheckViolationError,
                    match="Virtual observations are read-only",
                ):
                    async with connection.transaction():
                        await connection.execute(
                            """
                            INSERT INTO sensorthings."Observation" ("resultType", datastream_id, featuresofinterest_id)
                            VALUES (0, $1, 1)
                        """,
                            target,
                        )
                payload = await read_observations(
                    connection, target, properties["virtual"], "/v1.1/Observations", {}
                )
                assert len(payload["value"]) == 1
                row = payload["value"][0]
                assert row["@iot.id"] == visible_id and row["result"] == 12
                assert "FeatureOfInterest@iot.navigationLink" not in row
                sources = row["parameters"]["virtual"]["sources"]
                assert (
                    sources[1]["status"] == "unavailable"
                    and "datastreamId" not in sources[1]
                )
                assert (
                    sources[1]["observationId"] is None
                    and sources[1]["resultQuality"] is None
                )
                properties["virtual"]["expressions"][0]["expression"] = "T + A"
                properties["virtual"]["variables"] = {"selector": "P", "rows": [{"values": {"A": 1}}]}
                payload = await read_observations(
                    connection, target, properties["virtual"], "/v1.1/Observations", {}
                )
                row = payload["value"][0]
                assert row["result"] == -999.9
                details = row["parameters"]["virtual"]
                assert details["variables"] is None
                assert details["diagnostic"] == "variable_selector_unavailable"
                assert "datastreamId" not in details["sources"][1]
            finally:
                await transaction.rollback()

    asyncio.run(test_role())


@pytest.fixture
def versioned_database():
    yield from database.__wrapped__(True)


def test_guard_and_observation_version_history(versioned_database):
    run(
        versioned_database,
        """
        INSERT INTO sensorthings."Datastream" (id, name, description, "unitOfMeasurement",
            "observationType", properties, thing_id, sensor_id, observedproperty_id, commit_id)
        VALUES (1, 'Physical', 'Physical', '{}', 'test', '{}', 1, 1, 1, 1),
               (2, 'Virtual', 'Virtual', '{}', 'test', '{"virtual": {}}', 1, 1, 1, 1);
        INSERT INTO sensorthings."Observation" ("resultType", "resultNumber", datastream_id, featuresofinterest_id, commit_id)
        VALUES (0, 7, 1, 1, 1);
    """,
    )
    run(
        versioned_database,
        'UPDATE sensorthings."Observation" SET "resultNumber" = 8, "resultQuality" = \'42\' WHERE id = 1',
    )
    with pytest.raises(
        asyncpg.CheckViolationError, match="Virtual observations are read-only"
    ):
        run(
            versioned_database,
            'UPDATE sensorthings."Observation" SET datastream_id = 2 WHERE id = 1',
        )
    rows = run(
        versioned_database,
        """
        SELECT datastream_id, "resultNumber" FROM sensorthings_history."Observation" WHERE id = 1
    """,
        fetch=True,
    )
    assert [tuple(row) for row in rows] == [(1, 7)]

    async def read_current():
        async with versioned_database.acquire() as connection:
            config = definition(1, expression="T if T > 0 else 1e308 * 1e308")[
                "virtual"
            ]
            for mode in ("force_generic_plan", "force_custom_plan"):
                await connection.fetchval(
                    "SELECT set_config('plan_cache_mode', $1, false)", mode
                )
                result = await read_observations(
                    connection, 2, config, "/v1.1/Datastreams(2)/Observations", {}
                )
                assert [
                    (row["result"], row["resultQuality"]) for row in result["value"]
                ] == [(8, 42)]

    asyncio.run(read_current())
