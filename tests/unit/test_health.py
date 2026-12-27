import asyncio
from contextlib import asynccontextmanager

import pytest
from fastapi import HTTPException

import app.main as main


class FakeConnection:
    def __init__(self, error=None):
        self.error = error
        self.queries = []

    async def fetchval(self, query):
        self.queries.append(query)
        if self.error:
            raise self.error
        return 1


class FakePool:
    def __init__(self, error=None):
        self.connection = FakeConnection(error)

    @asynccontextmanager
    async def acquire(self):
        yield self.connection


def test_health_routes_are_available_at_root():
    paths = {route.path for route in main.app.routes if hasattr(route, "path")}

    assert {"/health/live", "/health/ready"} <= paths


def test_liveness_does_not_check_database():
    assert asyncio.run(main.liveness()) == {"status": "ok"}


def test_readiness_checks_database(monkeypatch):
    read_pool = FakePool()

    async def get_read_pool():
        return read_pool

    monkeypatch.setattr(main, "get_pool", get_read_pool)
    monkeypatch.setattr(main, "POSTGRES_PORT_WRITE", None)

    assert asyncio.run(main.readiness()) == {"status": "ok"}
    assert read_pool.connection.queries == ["SELECT 1"]


def test_readiness_checks_configured_write_database(monkeypatch):
    read_pool = FakePool()
    write_pool = FakePool()

    async def get_read_pool():
        return read_pool

    async def get_write_pool():
        return write_pool

    monkeypatch.setattr(main, "get_pool", get_read_pool)
    monkeypatch.setattr(main, "get_pool_w", get_write_pool)
    monkeypatch.setattr(main, "POSTGRES_PORT_WRITE", "5433")

    assert asyncio.run(main.readiness()) == {"status": "ok"}
    assert read_pool.connection.queries == ["SELECT 1"]
    assert write_pool.connection.queries == ["SELECT 1"]


def test_readiness_returns_503_when_database_is_unavailable(monkeypatch):
    async def get_read_pool():
        return FakePool(OSError("database unavailable"))

    monkeypatch.setattr(main, "get_pool", get_read_pool)
    monkeypatch.setattr(main, "POSTGRES_PORT_WRITE", None)

    with pytest.raises(HTTPException) as error:
        asyncio.run(main.readiness())

    assert error.value.status_code == 503
