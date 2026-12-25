import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from app.v1.endpoints.delete import filtered_delete_observation as filtered_del
from app.v1.endpoints.delete import functions as delete_functions
from app.v1.endpoints.exceptions import BadRequest


class _AsyncContext:
    def __init__(self, value=None):
        self._value = value

    async def __aenter__(self):
        return self._value

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeConnection:
    def __init__(self, matched_ids=None, commit_id=99):
        self.matched_ids = list(matched_ids or [])
        self.commit_id = commit_id
        self.executed = []
        self.fetched = []
        self.fetchvals = []

    def transaction(self):
        return _AsyncContext()

    async def execute(self, query, *args):
        self.executed.append((query.strip(), args))

    async def fetch(self, query, *args):
        self.fetched.append((query.strip(), args))
        return [{"id": obs_id} for obs_id in self.matched_ids]

    async def fetchval(self, query, *args):
        self.fetchvals.append((query.strip(), args))
        return self.commit_id


class _FakePool:
    def __init__(self, connection):
        self._connection = connection

    def acquire(self):
        return _AsyncContext(self._connection)


def _make_request(query="$filter=result gt 0"):
    return SimpleNamespace(
        query_params={"$filter": "result gt 0"},
        url=SimpleNamespace(path="/istsos4/v1.1/Observations", query=query),
    )


def test_versioning_missing_commit_message_raises_bad_request(monkeypatch):
    conn = _FakeConnection(matched_ids=[10, 11])
    pool = _FakePool(conn)
    deleted_calls = []

    async def fake_delete(connection, ids):
        deleted_calls.append(ids)
        return len(ids)

    monkeypatch.setattr(filtered_del, "VERSIONING", True)
    monkeypatch.setattr(filtered_del, "AUTHORIZATION", False)
    monkeypatch.setattr(delete_functions, "VERSIONING", True)
    monkeypatch.setattr(delete_functions, "AUTHORIZATION", False)
    monkeypatch.setattr(filtered_del, "delete_observations_by_ids", fake_delete)
    monkeypatch.setattr(
        filtered_del.sta2rest.STA2REST,
        "convert_filter_to_ids_query",
        lambda path: "SELECT id FROM sensorthings.\"Observation\"",
    )

    with pytest.raises(BadRequest, match="No commit message provided"):
        asyncio.run(
            filtered_del.delete_observations_filtered(
                request=_make_request(),
                commit_message=None,
                current_user=None,
                pool=pool,
            )
        )

    assert deleted_calls == []
    assert conn.fetchvals == []
    assert conn.fetched == []


def test_versioning_zero_matches_does_not_create_commit(monkeypatch):
    conn = _FakeConnection(matched_ids=[])
    pool = _FakePool(conn)
    deleted_calls = []

    async def fake_delete(connection, ids):
        deleted_calls.append(ids)
        return len(ids)

    monkeypatch.setattr(filtered_del, "VERSIONING", True)
    monkeypatch.setattr(filtered_del, "AUTHORIZATION", False)
    monkeypatch.setattr(delete_functions, "VERSIONING", True)
    monkeypatch.setattr(delete_functions, "AUTHORIZATION", False)
    monkeypatch.setattr(filtered_del, "delete_observations_by_ids", fake_delete)
    monkeypatch.setattr(
        filtered_del.sta2rest.STA2REST,
        "convert_filter_to_ids_query",
        lambda path: "SELECT id FROM sensorthings.\"Observation\"",
    )

    resp = asyncio.run(
        filtered_del.delete_observations_filtered(
            request=_make_request(),
            commit_message="cleanup bad readings",
            current_user=None,
            pool=pool,
        )
    )

    assert resp.status_code == 200
    assert json.loads(resp.body) == {"deleted": 0}
    assert deleted_calls == []
    assert conn.fetchvals == []


def test_versioning_anonymous_records_delete_commit_and_wildcard_target(
    monkeypatch,
):
    conn = _FakeConnection(matched_ids=[10, 11], commit_id=42)
    pool = _FakePool(conn)
    deleted_calls = []
    inserted = []

    async def fake_insert_commit(connection, payload, action):
        inserted.append((dict(payload), action))
        return 42

    async def fake_delete(connection, ids):
        deleted_calls.append(ids)
        return len(ids)

    monkeypatch.setattr(filtered_del, "VERSIONING", True)
    monkeypatch.setattr(filtered_del, "AUTHORIZATION", False)
    monkeypatch.setattr(delete_functions, "VERSIONING", True)
    monkeypatch.setattr(delete_functions, "AUTHORIZATION", False)
    monkeypatch.setattr(delete_functions, "insert_commit", fake_insert_commit)
    monkeypatch.setattr(filtered_del, "delete_observations_by_ids", fake_delete)
    monkeypatch.setattr(
        filtered_del.sta2rest.STA2REST,
        "convert_filter_to_ids_query",
        lambda path: "SELECT id FROM sensorthings.\"Observation\"",
    )

    resp = asyncio.run(
        filtered_del.delete_observations_filtered(
            request=_make_request(),
            commit_message="bulk remove outliers",
            current_user=None,
            pool=pool,
        )
    )

    assert resp.status_code == 200
    assert json.loads(resp.body) == {"deleted": 2}
    assert deleted_calls == [[10, 11]]
    assert inserted == [
        (
            {
                "message": "bulk remove outliers",
                "author": "anonymous",
                "encodingType": "text/plain",
            },
            "DELETE",
        )
    ]
    assert any(
        "istsos.delete_commit_id" in q and args == ("42", "Observation:*")
        for q, args in conn.executed
    )


def test_authorization_records_user_commit_and_resets_role(monkeypatch):
    conn = _FakeConnection(matched_ids=[10], commit_id=77)
    pool = _FakePool(conn)
    inserted = []
    deleted_calls = []
    current_user = {"id": 7, "username": "alice", "uri": "users/7"}

    async def fake_insert_commit(connection, payload, action):
        inserted.append((dict(payload), action))
        return 77

    async def fake_delete(connection, ids):
        deleted_calls.append(ids)
        return len(ids)

    monkeypatch.setattr(filtered_del, "VERSIONING", False)
    monkeypatch.setattr(filtered_del, "AUTHORIZATION", True)
    monkeypatch.setattr(delete_functions, "VERSIONING", False)
    monkeypatch.setattr(delete_functions, "AUTHORIZATION", True)
    monkeypatch.setattr(delete_functions, "insert_commit", fake_insert_commit)
    monkeypatch.setattr(filtered_del, "delete_observations_by_ids", fake_delete)
    monkeypatch.setattr(
        filtered_del.sta2rest.STA2REST,
        "convert_filter_to_ids_query",
        lambda path: "SELECT id FROM sensorthings.\"Observation\"",
    )

    resp = asyncio.run(
        filtered_del.delete_observations_filtered(
            request=_make_request(),
            commit_message="delete sensor fault",
            current_user=current_user,
            pool=pool,
        )
    )

    assert resp.status_code == 200
    assert json.loads(resp.body) == {"deleted": 1}
    assert deleted_calls == [[10]]
    assert inserted == [
        (
            {
                "message": "delete sensor fault",
                "author": "users/7",
                "encodingType": "text/plain",
                "user_id": 7,
            },
            "DELETE",
        )
    ]
    assert any(
        "istsos.delete_commit_id" in q and args == ("77", "Observation:*")
        for q, args in conn.executed
    )
    assert any(q == "RESET ROLE;" for q, _ in conn.executed)


def test_disabled_versioning_and_auth_skips_commit(monkeypatch):
    conn = _FakeConnection(matched_ids=[10])
    pool = _FakePool(conn)
    inserted = []
    deleted_calls = []

    async def fake_insert_commit(connection, payload, action):
        inserted.append((dict(payload), action))
        return 1

    async def fake_delete(connection, ids):
        deleted_calls.append(ids)
        return len(ids)

    monkeypatch.setattr(filtered_del, "VERSIONING", False)
    monkeypatch.setattr(filtered_del, "AUTHORIZATION", False)
    monkeypatch.setattr(delete_functions, "VERSIONING", False)
    monkeypatch.setattr(delete_functions, "AUTHORIZATION", False)
    monkeypatch.setattr(delete_functions, "insert_commit", fake_insert_commit)
    monkeypatch.setattr(filtered_del, "delete_observations_by_ids", fake_delete)
    monkeypatch.setattr(
        filtered_del.sta2rest.STA2REST,
        "convert_filter_to_ids_query",
        lambda path: "SELECT id FROM sensorthings.\"Observation\"",
    )

    resp = asyncio.run(
        filtered_del.delete_observations_filtered(
            request=_make_request(),
            commit_message=None,
            current_user=None,
            pool=pool,
        )
    )

    assert resp.status_code == 200
    assert json.loads(resp.body) == {"deleted": 1}
    assert deleted_calls == [[10]]
    assert inserted == []
    assert not any("istsos.delete_commit_id" in q for q, _ in conn.executed)


def test_versioning_trigger_supports_single_and_wildcard_delete_target():
    sql_path = (
        Path(__file__).resolve().parents[2]
        / "database"
        / "istsos_schema_versioning.sql"
    )
    sql = sql_path.read_text(encoding="utf-8")
    assert "IF (TG_OP = 'DELETE') THEN" in sql
    delete_section = sql.split("IF (TG_OP = 'DELETE') THEN", 1)[1].split(
        "END IF;", 1
    )[0]
    assert "target_table || ':' || OLD.id" in delete_section
    assert "target_table || ':*'" in delete_section
