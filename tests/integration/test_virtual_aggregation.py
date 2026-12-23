"""Aggregation with the official client, real API and PostgreSQL."""

import socket
from contextlib import closing, contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from threading import Thread
from time import monotonic, sleep

import psycopg
import pytest
import uvicorn
from app import VERSIONING, parse_internal_origin
from app.db.asyncpg_db import get_pool
from app.utils import utils
from app.v1.api import v1
from app.v1.endpoints.exception_handlers import register_exception_handlers
from app.v1.endpoints.read import aggregate
from fastapi import FastAPI
from fastapi.testclient import TestClient
from istsos4_client import Client
from psycopg.conninfo import make_conninfo
from service.buckets import Bucket
from service.calculation import CalculationSettings
from service.cycle import ChangeDetection, compute_plan, run_cycle
from service.planning import Plan
from service.recompute import Period, run_recompute
from service.source import OBSERVATION_FIELDS, Source, api_time
from service.store import Store

from .test_virtual_datastreams import (
    DSN,
    client,
    database,
    definition,
    run,
    sample,
    stream,
    versioned_database,
)

__all__ = ["client", "database", "versioned_database"]  # Reuse the Phase 2 fixtures.

pytestmark = pytest.mark.skipif(
    not DSN, reason="Set VIRTUAL_TEST_DSN to a disposable PostgreSQL/PostGIS server."
)
START = datetime(2026, 1, 1, tzinfo=UTC)
END = START + timedelta(hours=1)


def observation_path(datastream_id):
    return f"/v1.1/Datastreams({datastream_id})/Observations"


@contextmanager
def loopback_client(monkeypatch):
    app = FastAPI()
    app.mount("/v1.1", v1)  # Reuse the database dependencies from the HTTP fixture.
    server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = monotonic() + 5
            while not server.started and thread.is_alive() and monotonic() < deadline:
                sleep(0.02)
            assert server.started
            monkeypatch.setattr(utils, "INTERNAL_ORIGIN", parse_internal_origin(origin))
            with Client(f"{origin}/v1.1", max_retries=0) as transport:
                yield transport
        finally:
            server.should_exit = True
            thread.join(timeout=5)
            assert not thread.is_alive()


@pytest.fixture
def worker_client(client, monkeypatch):
    with loopback_client(monkeypatch) as transport:
        yield transport


def seed_series(database, stream_id, step, value):
    run(
        database,
        """
        INSERT INTO sensorthings."Observation" (
            datastream_id, featuresofinterest_id, "phenomenonTimeStart", "phenomenonTimeEnd",
            "resultType", "resultNumber", "resultQuality"
        )
        SELECT $1, 1, t, t, 0, CASE WHEN $3 = 0 THEN n ELSE $3 END, '15'::jsonb
        FROM generate_series($2::int, 60, $2) n
        CROSS JOIN LATERAL (SELECT $4::timestamptz + n * interval '1 minute' AS t) sample
        """,
        stream_id,
        step,
        value,
        START,
    )


def install_job(store, target):
    store.query_rows(
        """
        INSERT INTO aggregation.datastream_configuration
            (datastream_id, min_input_quality, utc_offset_minutes, start_time, end_time)
        VALUES (%s, 0, 0, %s, %s) RETURNING id
        """,
        (target, START, END),
    )
    store.commit()


@pytest.fixture
def aggregate_client(database):
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(aggregate.v1, prefix="/v1.1")
    app.dependency_overrides[get_pool] = lambda: database
    with TestClient(app) as http:
        yield http


def hourly(aggregate_client, target):
    return (
        aggregate_client.get(
            f"/v1.1/Datastreams({target})/Aggregates",
            params={"$func": "avg", "$interval": "PT1H"},
        )
        .raise_for_status()
        .json()["value"][0]
    )


def check_target_authorization(http, database, target, source, row, monkeypatch):
    roles = [f"{database.database}_{role}" for role in ("visible", "hidden")]
    visible, hidden = roles
    grants = ", ".join(roles)
    run(
        database,
        f"""
        CREATE ROLE {visible}; CREATE ROLE {hidden};
        GRANT USAGE ON SCHEMA sensorthings, aggregation TO {grants};
        GRANT SELECT ON sensorthings."Datastream", aggregation.observations_1hour TO {grants};
        ALTER TABLE sensorthings."Datastream" ENABLE ROW LEVEL SECURITY;
        CREATE POLICY phase3_visible_target ON sensorthings."Datastream"
        FOR SELECT TO {visible} USING (id = {target});
    """,
    )
    set_role = aggregate.set_role
    caller = visible

    async def role_for_request(connection, user):
        await set_role(connection, {"username": caller})
        assert not await connection.fetchval(
            'SELECT EXISTS(SELECT FROM sensorthings."Datastream" WHERE id = $1)', source
        )

    try:
        with monkeypatch.context() as patch:
            patch.setattr(aggregate, "ANONYMOUS_VIEWER", 1)
            patch.setattr(aggregate, "set_role", role_for_request)
            assert hourly(http, target) == row
            caller = hidden
            denied = http.get(
                f"/v1.1/Datastreams({target})/Aggregates",
                params={"$func": "avg", "$interval": "PT1H"},
            )
            assert denied.status_code == 404
    finally:
        run(
            database,
            f"""
            DROP POLICY phase3_visible_target ON sensorthings."Datastream";
            ALTER TABLE sensorthings."Datastream" DISABLE ROW LEVEL SECURITY;
            DROP OWNED BY {grants}; DROP ROLE {grants};
        """,
        )


@pytest.mark.parametrize("ignore_quality", [False, True])
def test_virtual_api_pages_existing_store_lock_and_aggregate_read(
    client, database, aggregate_client, monkeypatch, worker_client, ignore_quality
):
    t, p = (
        stream(client, f"Aggregation minutes {ignore_quality}"),
        stream(client, f"Aggregation ten minutes {ignore_quality}"),
    )
    seed_series(database, t, 1, 0)
    seed_series(database, p, 10, 2)
    properties = {**definition(t, p), "samplingFrequency": "PT1M", "constraints": [{}]}
    properties["virtual"]["expressions"] = [
        {"validTo": "2026-01-01T00:30:00Z", "expression": "T + P + A"},
        {"validFrom": "2026-01-01T00:30:00Z", "expression": "T - P + A"},
    ]
    properties["virtual"].update(variables={"rows": [{"values": {"A": 0}}]}, resultPrecision=2)
    target = stream(client, f"Aggregation mixed virtual {ignore_quality}", properties)
    uri = f"/v1.1/Datastreams({target})"
    source = Source(worker_client, page_size=7)
    dsn = make_conninfo(DSN, dbname=database.database)
    store = Store.connect(dsn)
    original = store.upsert_results
    lock_verified = False

    def upsert_with_concurrent_editor(datastream_id, interval, results):
        nonlocal lock_verified
        if datastream_id == target and not lock_verified:
            with psycopg.connect(dsn) as editor:
                editor.execute("SET LOCAL lock_timeout = '100ms'")
                with pytest.raises(psycopg.errors.LockNotAvailable):
                    editor.execute(
                        'UPDATE sensorthings."Datastream" SET description = %s WHERE id = %s',
                        ("Blocked until the worker publishes", target),
                    )
                editor.rollback()
            lock_verified = True
        return original(datastream_id, interval, results)

    try:
        monkeypatch.setattr(store, "database_now", lambda: END)
        install_job(store, target)
        store.query_rows(
            """UPDATE aggregation.datastream_configuration
               SET ignore_quality = %s, missing_values = '{}', min_input_quality = 3
               WHERE datastream_id = %s RETURNING id""",
            (ignore_quality, target),
        )
        store.commit()
        monkeypatch.setattr(store, "upsert_results", upsert_with_concurrent_editor)
        report = run_cycle(store, source, changes=ChangeDetection(versioning=True))
        assert report.ok and report.watermark_saved, report.datastreams
        assert lock_verified
        row = hourly(aggregate_client, target)
        assert row["result"] == pytest.approx(206 / 6)
        params = row["parameters"]
        assert (
            params["expectedCount"],
            params["countTotal"],
            params["countNumeric"],
            params["countAccepted"],
        ) == (60, 60, 6, 6)
        assert params["coverage"] == pytest.approx(0.1)
        check_target_authorization(
            aggregate_client, database, target, t, row, monkeypatch
        )
        assert (
            client.get(uri + "/Observations", params={"$top": 1})
            .json()["value"][0]
            .get("@iot.selfLink")
            is None
        )

        observe = source.observations
        period = Period(START, END, ("PT1H",))

        def edit_metadata_after_read(datastream_id, first, last, *, virtual):
            observations = observe(datastream_id, first, last, virtual=virtual)
            client.patch(
                uri, json={"description": "New description"}
            ).raise_for_status()
            return observations

        with monkeypatch.context() as during:
            during.setattr(source, "observations", edit_metadata_after_read)
            assert run_recompute(store, source, [target], period)[0].error is None
        row = hourly(aggregate_client, target)

        # Read a whole plan using the old definition, then edit it before the final comparison.
        changed = deepcopy(properties)
        changed["virtual"]["variables"]["rows"][0]["values"]["A"] = 1.49

        edited = False

        def edit_after_read(datastream_id, first, last, *, virtual):
            nonlocal edited
            observations = observe(datastream_id, first, last, virtual=virtual)
            if datastream_id == target and not edited:
                client.patch(uri, json={"properties": changed}).raise_for_status()
                edited = True
            return observations

        with monkeypatch.context() as during:
            during.setattr(source, "observations", edit_after_read)
            failed = run_recompute(store, source, [target], period)[0]
        assert "changed during calculation" in failed.error
        assert hourly(aggregate_client, target) == row

        # The coefficient edit applies immediately to live reads.
        assert (
            client.get(uri + "/Observations", params={"$top": 1, "$filter": "result gt 0"}).json()["value"][0][
                "result"
            ]
            == 13.49
        )
        assert hourly(aggregate_client, target) == row
        assert run_recompute(store, source, [target], period)[0].error is None
        assert hourly(aggregate_client, target)["result"] == pytest.approx(206 / 6 + 1.49)

        changed["virtual"]["resultPrecision"] = 0
        edited = False
        monkeypatch.setattr(store, "database_now", lambda: END + timedelta(minutes=1))
        with monkeypatch.context() as during:
            during.setattr(source, "observations", edit_after_read)
            failed_cycle = run_cycle(store, source, changes=ChangeDetection(versioning=True))
        assert not failed_cycle.watermark_saved
        failed_target = next(item for item in failed_cycle.datastreams if item.datastream_id == target)
        assert "changed during calculation" in failed_target.error
        assert store.watermark() == END
        assert hourly(aggregate_client, target)["result"] == pytest.approx(206 / 6 + 1.49)
        assert run_cycle(store, source, changes=ChangeDetection(versioning=True)).watermark_saved
        assert hourly(aggregate_client, target)["result"] == pytest.approx(206 / 6 + 1)
    finally:
        store.close()


def test_navigation_pages_ties_matching_sources_and_deletion(client, worker_client):
    t, p = (
        stream(client, "Aggregation interval T"),
        stream(client, "Aggregation interval P"),
    )
    stamp = "2026-01-01T00:10:00Z"
    interval = stamp + "/2026-01-01T00:11:00Z"
    t_first = sample(client, t, stamp, 5, 15)
    t_second = sample(client, t, interval, 7, 15)
    sample(client, p, stamp, 2, 15)
    sample(client, p, interval, 3, 15)
    target = stream(client, "Aggregation virtual ties", definition(t, p))
    source = Source(worker_client, page_size=1)
    rows = source.observations(target, START, END, virtual=True)
    assert [(row.phenomenon_time, row.result, row.result_quality) for row in rows] == [
        (START + timedelta(minutes=10), 7, 15),
        (START + timedelta(minutes=10), 10, 15),
    ]
    cutoff = START + timedelta(minutes=10)
    assert source.observations(target, START, cutoff, virtual=True) == rows
    assert source.last_observation_time(target, cutoff, virtual=True) == cutoff
    plan = Plan(cutoff, {"PT10M": (Bucket(START, cutoff),)})
    for closure in ("right_closed", "left_closed"):
        settings = CalculationSettings(
            0, boundary_mode=closure, sampling_step=timedelta(minutes=1)
        )
        buckets = compute_plan(source, target, plan, settings, None, virtual=True)["PT10M"]
        if closure == "right_closed":
            assert len(buckets) == 1 and buckets[0].sum_value == 17
        else:
            assert buckets == []
    body = (
        client.get(observation_path(target), params={"$top": 1})
        .raise_for_status()
        .json()
    )
    assert body["value"][0]["@iot.id"] == t_first
    assert client.get(body["@iot.nextLink"]).json()["value"][0]["@iot.id"] == t_second

    client.delete(f"/v1.1/Datastreams({p})").raise_for_status()
    rows = source.observations(target, START, END, virtual=True)
    assert len(rows) == 2 and all(
        row.result is None and row.result_quality == 0 for row in rows
    )
    client.delete(f"/v1.1/Datastreams({t})").raise_for_status()
    assert source.observations(target, START, END, virtual=True) == []


def test_event_job_applies_quality_to_rounded_variable_results(client, database, worker_client, monkeypatch):
    physical = stream(client, "Event variable source")
    for minute, value, quality in [(10, 1.25, 15), (20, -999.9, 0), (30, 2.25, 0), (60, 4.25, 15)]:
        sample(client, physical, api_time(START + timedelta(minutes=minute)), value, quality)
    properties = {**definition(physical, expression="T + A"), "constraints": [{}]}
    properties["virtual"].update(variables={"rows": [{"values": {"A": 1}}]}, resultPrecision=1)
    target = stream(client, "Variable event target", properties)
    reference = stream(client, "Variable event reference", properties)
    with closing(Store.connect(make_conninfo(DSN, dbname=database.database))) as store:
        store.query_rows(
            """INSERT INTO aggregation.datastream_configuration
               (datastream_id, mode, reference_datastream_id, min_input_quality,
                utc_offset_minutes, start_time, end_time, missing_values)
               VALUES (%s, 'event', %s, 3, 0, %s, %s, '{}') RETURNING id""",
            (target, reference, START, END),
        )
        store.commit()
        monkeypatch.setattr(store, "database_now", lambda: END)
        report = run_cycle(store, Source(worker_client, page_size=2), test_only=True, datastream_ids=[target])
        assert report.ok, report.datastreams
        hour, = report.datastreams[0].results["PT1H"]
        assert (hour.count_total, hour.count_numeric, hour.count_accepted) == (4, 3, 2)
        assert hour.sum_value == pytest.approx(7.6)


@pytest.mark.skipif(VERSIONING, reason="Unversioned HTTP fixture")
def test_physical_navigation_matches_root_temporal_queries(client):
    target = stream(client, "Aggregation physical equivalence")
    sample(client, target, "2026-01-01T00:10:00Z", 5)
    sample(client, target, "2026-01-01T00:20:00Z/2026-01-01T00:21:00Z", 7)
    for filters, direction, top in [
        (
            "phenomenonTime ge 2026-01-01T00:00:00Z and phenomenonTime le 2026-01-01T01:00:00Z",
            "asc",
            1,
        ),
        ("phenomenonTime le 2026-01-01T00:21:00Z", "desc", 1),
        ("phenomenonTime gt 2026-01-01T01:00:00Z", "asc", 2),
    ]:
        queries = {
            "$orderby": "phenomenonTime " + direction,
            "$top": top,
            "$select": OBSERVATION_FIELDS,
        }
        global_page = (
            client.get(
                "/v1.1/Observations",
                params={
                    **queries,
                    "$filter": f"Datastream/@iot.id eq {target} and " + filters,
                },
            )
            .raise_for_status()
            .json()
        )
        nav_page = (
            client.get(observation_path(target), params={**queries, "$filter": filters})
            .raise_for_status()
            .json()
        )
        assert nav_page["value"] == global_page["value"]
        if "@iot.nextLink" in global_page:
            assert (
                client.get(nav_page["@iot.nextLink"]).json()["value"]
                == client.get(global_page["@iot.nextLink"]).json()["value"]
            )


@pytest.mark.skipif(VERSIONING, reason="Unversioned HTTP fixture")
def test_installed_client_physical_worker_retrieval(client, worker_client):
    assert version("istsos4-client") == "0.5.0"
    target = stream(
        client, "Aggregation installed-client source", {"samplingFrequency": "PT1M"}
    )
    for i in range(1, 4):
        sample(client, target, f"2026-01-01T00:0{i}:00Z", i)
    source = Source(worker_client, page_size=2)
    assert source.datastream_info(target).sampling_step == timedelta(minutes=1)
    assert source.first_observation_time(target) == START + timedelta(minutes=1)
    assert source.last_observation_time(target) == START + timedelta(minutes=3)
    assert [row.result for row in source.observations(target, START, END)] == [1, 2, 3]


@pytest.mark.skipif(
    not VERSIONING,
    reason="Run with VERSIONING=1 for physical navigation version filtering",
)
def test_versioned_navigation_matches_root_change_filter(versioned_database, monkeypatch):
    pool = versioned_database
    rows = run(
        pool,
        """
        INSERT INTO sensorthings."Datastream"
            (name, description, "observationType", "unitOfMeasurement", thing_id, sensor_id, observedproperty_id, commit_id)
        VALUES ('versioned aggregation source', 'test', 'test', '{}', 1, 1, 1, 1)
        RETURNING id
    """,
        fetch=True,
    )
    target = rows[0]["id"]
    run(
        pool,
        """
        INSERT INTO sensorthings."Observation" (
            datastream_id, featuresofinterest_id, "phenomenonTimeStart", "phenomenonTimeEnd",
            "resultType", "resultNumber", commit_id
        ) VALUES ($1, 1, $2, $2, 0, 3, 1)
    """,
        target,
        START,
    )
    since = run(
        pool,
        'SELECT lower("systemTimeValidity") AS start FROM sensorthings."Observation" WHERE datastream_id = $1',
        target,
        fetch=True,
    )[0]["start"]
    run(
        pool,
        'UPDATE sensorthings."Observation" SET "resultNumber"=9 WHERE datastream_id = $1',
        target,
    )
    until = run(
        pool,
        'SELECT lower("systemTimeValidity") AS start FROM sensorthings."Observation" WHERE datastream_id = $1',
        target,
        fetch=True,
    )[0]["start"]
    filters = f"lower(systemTimeValidity) gt {api_time(since)} and lower(systemTimeValidity) le {api_time(until)}"
    fixture = client.__wrapped__(pool)
    http = next(fixture)
    try:
        params = {
            "$select": OBSERVATION_FIELDS,
            "$orderby": "phenomenonTime asc",
            "$top": 2,
        }
        global_rows = (
            http.get(
                "/v1.1/Observations",
                params={
                    **params,
                    "$filter": f"Datastream/@iot.id eq {target} and " + filters,
                },
            )
            .raise_for_status()
            .json()["value"]
        )
        nav_rows = (
            http.get(observation_path(target), params={**params, "$filter": filters})
            .raise_for_status()
            .json()["value"]
        )
        assert nav_rows == global_rows and [row["result"] for row in nav_rows] == [9]
        with loopback_client(monkeypatch) as transport:
            changed = Source(transport, page_size=1).changed_observations(target, since, until)
        assert [row.result for row in changed] == [9]
    finally:
        fixture.close()
