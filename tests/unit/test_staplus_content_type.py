import asyncio
import json

import pytest

from app.v1.endpoints.create import staplus


class FakeConnection:
    def transaction(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, *args, **kwargs):
        return None


class FakePool:
    def acquire(self):
        return FakeConnection()


class FakeRequest:
    def __init__(self, content_type):
        self.headers = (
            {} if content_type is None else {"content-type": content_type}
        )


async def fake_insert(connection, payload, commit_id=None):
    return 1, "http://localhost/Parties(1)"


async def fake_set_commit(connection, message, user):
    return None


def create_party(content_type, monkeypatch):
    monkeypatch.setattr(staplus, "set_commit", fake_set_commit)
    return asyncio.run(
        staplus.create_staplus_entity(
            FakeRequest(content_type),
            {"displayName": "Team", "role": "institutional"},
            staplus.PARTY_KEYS,
            fake_insert,
            None,
            None,
            FakePool(),
            "Party already exists.",
        )
    )


@pytest.mark.parametrize(
    "content_type",
    [
        "application/json",
        "application/json; charset=utf-8",
        "Application/JSON; charset=UTF-8",
    ],
)
def test_json_content_types_are_accepted(content_type, monkeypatch):
    response = create_party(content_type, monkeypatch)
    assert response.status_code == 201
    assert response.headers["location"] == "http://localhost/Parties(1)"


@pytest.mark.parametrize(
    "content_type", [None, "text/plain", "application/xml"]
)
def test_non_json_content_types_are_rejected(content_type, monkeypatch):
    response = create_party(content_type, monkeypatch)
    assert response.status_code == 400
    assert json.loads(response.body)["message"] == (
        "Only content-type application/json is supported."
    )
